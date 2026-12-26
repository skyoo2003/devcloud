// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"bytes"
	"cmp"
	"database/sql"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/url"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

const s3Namespace = ` xmlns="http://s3.amazonaws.com/doc/2006-03-01/"`

// bucketConfig describes a bucket sub-resource that S3 stores as one XML
// document and returns unchanged.
type bucketConfig struct {
	root string // root element of the document

	// What GET answers while nothing is stored: a document, or a 404 error.
	unset       string
	missingCode string

	deletable bool
}

// bucketConfigs maps a query parameter to its sub-resource. DevCloud stores
// these settings but does not act on them.
var bucketConfigs = map[string]bucketConfig{
	"accelerate": {root: "AccelerateConfiguration", unset: `<AccelerateConfiguration` + s3Namespace + `/>`},
	"encryption": {root: "ServerSideEncryptionConfiguration", deletable: true,
		unset: `<ServerSideEncryptionConfiguration` + s3Namespace + `><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>false</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>`},
	"lifecycle":         {root: "LifecycleConfiguration", missingCode: "NoSuchLifecycleConfiguration", deletable: true},
	"logging":           {root: "BucketLoggingStatus", unset: `<BucketLoggingStatus` + s3Namespace + `/>`},
	"object-lock":       {root: "ObjectLockConfiguration", missingCode: "ObjectLockConfigurationNotFoundError"},
	"ownershipControls": {root: "OwnershipControls", missingCode: "OwnershipControlsNotFoundError", deletable: true},
	"publicAccessBlock": {root: "PublicAccessBlockConfiguration", missingCode: "NoSuchPublicAccessBlockConfiguration", deletable: true},
	"replication":       {root: "ReplicationConfiguration", missingCode: "ReplicationConfigurationNotFoundError", deletable: true},
	"requestPayment":    {root: "RequestPaymentConfiguration", unset: `<RequestPaymentConfiguration` + s3Namespace + `><Payer>BucketOwner</Payer></RequestPaymentConfiguration>`},
	"website":           {root: "WebsiteConfiguration", missingCode: "NoSuchWebsiteConfiguration", deletable: true},
}

func bucketConfigName(q url.Values) string {
	for name := range q {
		if _, ok := bucketConfigs[name]; ok {
			return name
		}
	}
	return ""
}

func (p *S3Provider) handleBucketConfig(bucket, name string, req *http.Request) (*plugin.Response, error) {
	config := bucketConfigs[name]
	if _, err := p.metaStore.GetDirectoryBucket(bucket, defaultAccountID); err != nil {
		return responseForS3Error(err)
	}
	switch {
	case req.Method == http.MethodGet:
		document, err := p.metaStore.GetBucketConfig(bucket, defaultAccountID, name)
		if errors.Is(err, sql.ErrNoRows) {
			if config.missingCode != "" {
				return xmlError(config.missingCode, "The "+config.root+" of the bucket was not found", http.StatusNotFound), nil
			}
			document = config.unset
		} else if err != nil {
			return nil, err
		}
		resp := &plugin.Response{StatusCode: http.StatusOK, ContentType: "application/xml", Body: []byte(document)}
		return p.withTransitionSize(resp, bucket, name)
	case req.Method == http.MethodPut:
		document, err := readBody(req)
		if err != nil {
			return nil, err
		}
		if !isXMLDocument(document, config.root) {
			return xmlError("MalformedXML", "The XML you provided was not well-formed or did not validate against our published schema", http.StatusBadRequest), nil
		}
		if err := p.metaStore.PutBucketConfig(bucket, defaultAccountID, name, string(document)); err != nil {
			return nil, err
		}
		if name == "lifecycle" {
			size := cmp.Or(req.Header.Get(transitionSizeHeader), "all_storage_classes_128K")
			if err := p.metaStore.PutBucketConfig(bucket, defaultAccountID, transitionSizeHeader, size); err != nil {
				return nil, err
			}
		}
		return p.withTransitionSize(&plugin.Response{StatusCode: http.StatusOK}, bucket, name)
	case req.Method == http.MethodDelete && config.deletable:
		if err := p.metaStore.DeleteBucketConfig(bucket, defaultAccountID, name); err != nil {
			return nil, err
		}
		return &plugin.Response{StatusCode: http.StatusNoContent}, nil
	}
	return xmlError("MethodNotAllowed", "The specified method is not allowed against this resource", http.StatusMethodNotAllowed), nil
}

// transitionSizeHeader is the one lifecycle setting that S3 carries outside the
// document. It is stored as a row of its own.
const transitionSizeHeader = "x-amz-transition-default-minimum-object-size"

func (p *S3Provider) withTransitionSize(resp *plugin.Response, bucket, name string) (*plugin.Response, error) {
	if name != "lifecycle" {
		return resp, nil
	}
	size, err := p.metaStore.GetBucketConfig(bucket, defaultAccountID, transitionSizeHeader)
	if err != nil {
		return nil, err
	}
	resp.Headers = map[string]string{transitionSizeHeader: size}
	return resp, nil
}

// isXMLDocument reports whether document is well-formed and has the given root.
func isXMLDocument(document []byte, root string) bool {
	decoder := xml.NewDecoder(bytes.NewReader(document))
	first := ""
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return first == root
		}
		if err != nil {
			return false
		}
		if start, ok := token.(xml.StartElement); ok && first == "" {
			first = start.Name.Local
		}
	}
}

// GetBucketConfig returns a stored sub-resource document, or sql.ErrNoRows.
func (s *MetadataStore) GetBucketConfig(bucket, accountID, name string) (string, error) {
	var document string
	err := s.store.DB().QueryRow(
		`SELECT document FROM bucket_configs WHERE bucket = ? AND account_id = ? AND name = ?;`,
		bucket, accountID, name,
	).Scan(&document)
	return document, err
}

// PutBucketConfig stores a sub-resource document.
func (s *MetadataStore) PutBucketConfig(bucket, accountID, name, document string) error {
	_, err := s.store.DB().Exec(
		`INSERT OR REPLACE INTO bucket_configs (bucket, account_id, name, document) VALUES (?, ?, ?, ?);`,
		bucket, accountID, name, document,
	)
	return err
}

// DeleteBucketConfig removes a sub-resource document.
func (s *MetadataStore) DeleteBucketConfig(bucket, accountID, name string) error {
	_, err := s.store.DB().Exec(
		`DELETE FROM bucket_configs WHERE bucket = ? AND account_id = ? AND name = ?;`,
		bucket, accountID, name,
	)
	return err
}
