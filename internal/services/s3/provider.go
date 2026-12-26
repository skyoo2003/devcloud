// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"bytes"
	"cmp"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"

	"github.com/skyoo2003/devcloud/internal/shared"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

const defaultAccountID = plugin.DefaultAccountID

// S3Provider implements plugin.ServicePlugin using FileStore and MetadataStore.
type S3Provider struct {
	fileStore          *FileStore
	metaStore          *MetadataStore
	objectMu           sync.Mutex
	multipartMu        sync.Mutex
	notificationCtx    context.Context
	notificationCancel context.CancelFunc
	notificationMu     sync.Mutex
	notificationWG     sync.WaitGroup
	closing            bool
	serverPort         int // used to emit event notifications; 0 means disabled
}

// ServiceID returns the unique identifier for this plugin.
func (p *S3Provider) ServiceID() string { return "s3" }

// ServiceName returns the human-readable name for this plugin.
func (p *S3Provider) ServiceName() string { return "Amazon S3" }

// Protocol returns the wire protocol used by this plugin.
func (p *S3Provider) Protocol() plugin.ProtocolType { return plugin.ProtocolRESTXML }

// Init initialises the FileStore and MetadataStore from cfg.
func (p *S3Provider) Init(cfg plugin.PluginConfig) error {
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return fmt.Errorf("init s3: %w", err)
	}

	p.notificationCtx, p.notificationCancel = context.WithCancel(context.Background())
	p.fileStore = NewFileStore(cfg.DataDir)

	dbPath := filepath.Join(cfg.DataDir, "meta.db")
	if v, ok := cfg.Options["db_path"]; ok {
		if s, ok := v.(string); ok && s != "" {
			dbPath = s
		}
	}

	var err error
	p.metaStore, err = NewMetadataStore(dbPath)
	if err != nil {
		return err
	}
	used, err := p.metaStore.ObjectFiles()
	if err != nil {
		return errors.Join(err, p.metaStore.Close())
	}
	if err := p.fileStore.DeleteUnusedObjects(used); err != nil {
		slog.Warn("s3: could not delete unused object files", "error", err)
	}

	if v, ok := cfg.Options["server_port"]; ok {
		switch port := v.(type) {
		case int:
			p.serverPort = port
		case int64:
			p.serverPort = int(port)
		}
	}

	return nil
}

// Shutdown closes the MetadataStore.
func (p *S3Provider) Shutdown(_ context.Context) error {
	p.notificationMu.Lock()
	p.closing = true
	if p.notificationCancel != nil {
		p.notificationCancel()
	}
	p.notificationMu.Unlock()
	p.notificationWG.Wait()
	if p.metaStore != nil {
		return p.metaStore.Close()
	}
	return nil
}

// HandleRequest routes the incoming HTTP request to the appropriate S3 operation.
func (p *S3Provider) HandleRequest(ctx context.Context, op string, req *http.Request) (*plugin.Response, error) {
	// Read uploads before taking the lock, so a slow client holds up only itself.
	// shortcut: every upload in flight is held in memory, spool to a temporary
	// file if large parallel uploads need too much.
	if req.Body != nil && (req.Method == http.MethodPut || req.Method == http.MethodPost) {
		data, err := readUpload(req)
		if err != nil {
			return responseForS3Error(err)
		}
		if err := checkContentMD5(req.Header, data); err != nil {
			return responseForS3Error(err)
		}
		req.Body = heldBody{bytes.NewBuffer(data)}
	}
	p.objectMu.Lock()
	defer p.objectMu.Unlock()
	return p.handleRequestLocked(ctx, op, req)
}

// heldBody is a request body that is already in memory.
type heldBody struct{ *bytes.Buffer }

func (heldBody) Close() error { return nil }

// readBody returns the request body, without a second copy when it is held.
func readBody(req *http.Request) ([]byte, error) {
	if held, ok := req.Body.(heldBody); ok {
		return held.Bytes(), nil
	}
	return io.ReadAll(req.Body)
}

func (p *S3Provider) handleRequestLocked(ctx context.Context, _ string, req *http.Request) (*plugin.Response, error) {
	bucket, key := splitBucketKey(req.URL.Path)
	q := req.URL.Query()
	if _, rename := q["renameObject"]; rename || q.Get("x-id") == "RenameObject" {
		if req.Method != http.MethodPut {
			return xmlError("MethodNotAllowed", "rename requires PUT", 405), nil
		}
		return p.renameObject(ctx, bucket, key, req)
	}
	if _, session := q["session"]; session || q.Get("x-id") == "CreateSession" {
		if req.Method != http.MethodGet {
			return xmlError("MethodNotAllowed", "session requires GET", 405), nil
		}
		if bucket == "" || key != "" {
			return xmlError("InvalidRequest", "session requires bucket path", 400), nil
		}
		return p.createDirectorySession(ctx, bucket, req)
	}
	if q.Get("x-id") == "UploadPartCopy" && req.Method != http.MethodPut {
		return xmlError("MethodNotAllowed", "copy part requires PUT", 405), nil
	}
	if req.URL.Path == "/WriteGetObjectResponse" || q.Get("x-id") == "WriteGetObjectResponse" {
		if req.Method != http.MethodPost {
			return xmlError("MethodNotAllowed", "WriteGetObjectResponse requires POST", 405), nil
		}
		return p.writeGetObjectResponse(ctx, req)
	}
	if operation := directoryOperation(bucket, key, req); operation != "" {
		info, err := p.metaStore.GetDirectoryBucket(bucket, defaultAccountID)
		if err != nil && !errors.Is(err, ErrBucketNotFound) {
			return nil, err
		}
		if info != nil {
			if err := p.authorizeDirectoryOperation(info, operation, req, time.Now()); err != nil {
				return responseForS3Error(err)
			}
		}
	}

	if name := bucketConfigName(q); name != "" && bucket != "" && key == "" {
		return p.handleBucketConfig(bucket, name, req)
	}
	if key != "" {
		if err := checkObjectParams(req.Method, q); err != nil {
			return responseForS3Error(err)
		}
	}

	switch req.Method {
	case http.MethodGet:
		if bucket == "" {
			return p.listBuckets(ctx)
		}
		if key == "" {
			// Bucket-level subresource checks
			if _, ok := q["uploads"]; ok {
				return p.listMultipartUploads(ctx, bucket)
			}
			if _, ok := q["policy"]; ok {
				return p.getBucketPolicy(ctx, bucket)
			}
			if _, ok := q["location"]; ok {
				return p.getBucketLocation(ctx, bucket)
			}
			if _, ok := q["versioning"]; ok {
				return p.getBucketVersioning(ctx, bucket)
			}
			if _, ok := q["cors"]; ok {
				return p.getBucketCors(ctx, bucket)
			}
			if _, ok := q["tagging"]; ok {
				return p.getBucketTagging(ctx, bucket)
			}
			if _, ok := q["acl"]; ok {
				return p.getBucketACL(ctx, bucket)
			}
			if _, ok := q["notification"]; ok {
				return p.getBucketNotification(ctx, bucket)
			}
			// Everything above named a sub-resource this provider serves. What
			// is left is either a bucket listing or a sub-resource nothing here
			// implements, and falling through treated both as a listing — so
			// GET /{bucket}?analytics answered 200 with <ListBucketResult> and
			// botocore read it as a successful
			// ListBucketAnalyticsConfigurations. A fabricated success, and the
			// same fall-through covered ?inventory, ?metrics, ?replication,
			// ?lifecycle, ?encryption, ?versions and ?object-lock.
			//
			// The check is on the parameters a listing actually carries rather
			// than on a list of sub-resource names, so a sub-resource AWS adds
			// tomorrow declines on its own instead of being served as a listing
			// until somebody notices.
			if sub, unhandled := unhandledSubresource(q); unhandled {
				return xmlError("NotImplemented",
					"the "+sub+" sub-resource is not implemented", http.StatusNotImplemented), nil
			}
			if q.Get("list-type") == "2" {
				return p.listObjectsV2(ctx, bucket, q)
			}
			return p.listObjects(ctx, bucket, q)
		}
		// Object-level subresource checks
		if _, ok := q["tagging"]; ok {
			return p.getObjectTagging(ctx, bucket, key)
		}
		if q.Has("uploadId") {
			return p.listParts(ctx, bucket, key, q.Get("uploadId"))
		}
		return p.readObject(ctx, bucket, key, req)

	case http.MethodPut:
		if bucket == "" {
			return xmlError("InvalidRequest", "bucket name required", http.StatusBadRequest), nil
		}
		if q.Get("x-id") == "UploadPartCopy" {
			return p.uploadPartCopy(ctx, bucket, key, q.Get("uploadId"), q.Get("partNumber"), req)
		}
		if key == "" {
			// Bucket-level subresource checks
			if _, ok := q["policy"]; ok {
				return p.putBucketPolicy(ctx, bucket, req)
			}
			if _, ok := q["versioning"]; ok {
				return p.putBucketVersioning(ctx, bucket, req)
			}
			if _, ok := q["cors"]; ok {
				return p.putBucketCors(ctx, bucket, req)
			}
			if _, ok := q["tagging"]; ok {
				return p.putBucketTagging(ctx, bucket, req)
			}
			if _, ok := q["acl"]; ok {
				return p.putBucketACL(ctx, bucket, req)
			}
			if _, ok := q["notification"]; ok {
				return p.putBucketNotification(ctx, bucket, req)
			}
			// A query parameter on a bucket PUT identifies a bucket
			// sub-resource. Do not mistake an unimplemented one for CreateBucket:
			// the gateway can then offer its generic CRUD implementation when one
			// is registered for the operation.
			if _, unhandled := unhandledSubresource(q); unhandled {
				return nil, plugin.ErrUnhandledOp
			}
			return p.createBucket(ctx, bucket, req)
		}
		// Object-level subresource checks
		if _, ok := q["tagging"]; ok {
			return p.putObjectTagging(ctx, bucket, key, req)
		}
		_, hasPart := q["partNumber"]
		_, hasUpload := q["uploadId"]
		if _, hasCopy := req.Header[http.CanonicalHeaderKey("X-Amz-Copy-Source")]; q.Get("x-id") == "UploadPartCopy" || hasCopy && (hasPart || hasUpload) {
			return p.uploadPartCopy(ctx, bucket, key, q.Get("uploadId"), q.Get("partNumber"), req)
		}
		if hasPart || hasUpload {
			partNumberStr := q.Get("partNumber")
			uploadID := q.Get("uploadId")
			return p.uploadPart(ctx, bucket, key, uploadID, partNumberStr, req)
		}
		if copySource := req.Header.Get("X-Amz-Copy-Source"); copySource != "" {
			return p.copyObject(ctx, bucket, key, copySource, req.Header)
		}
		return p.putObject(ctx, bucket, key, req)

	case http.MethodDelete:
		if bucket == "" {
			return xmlError("InvalidRequest", "bucket name required", http.StatusBadRequest), nil
		}
		if key == "" {
			// Bucket-level subresource checks
			if _, ok := q["policy"]; ok {
				return p.deleteBucketPolicy(ctx, bucket)
			}
			if _, ok := q["cors"]; ok {
				return p.deleteBucketCors(ctx, bucket)
			}
			if _, ok := q["tagging"]; ok {
				return p.deleteBucketTagging(ctx, bucket)
			}
			// Deleting an unknown setting must never delete the bucket.
			if _, unhandled := unhandledSubresource(q); unhandled {
				return nil, plugin.ErrUnhandledOp
			}
			return p.deleteBucket(ctx, bucket)
		}
		// Object-level subresource checks
		if _, ok := q["tagging"]; ok {
			return p.deleteObjectTagging(ctx, bucket, key)
		}
		if q.Has("uploadId") {
			return p.abortMultipartUpload(ctx, bucket, key, q.Get("uploadId"))
		}
		return p.deleteObject(ctx, bucket, key)

	case http.MethodHead:
		if key == "" {
			return p.headBucket(ctx, bucket)
		}
		return p.readObject(ctx, bucket, key, req)

	case http.MethodPost:
		if bucket != "" && key != "" {
			if _, ok := q["restore"]; ok || q.Get("x-id") == "RestoreObject" {
				return p.restoreObject(ctx, bucket, key, req)
			}
			if _, ok := q["select"]; ok || q.Get("x-id") == "SelectObjectContent" {
				return p.selectObjectContent(ctx, bucket, key, req)
			}
			if _, ok := q["uploads"]; ok {
				return p.createMultipartUpload(ctx, bucket, key, req)
			}
			if uploadID := q.Get("uploadId"); uploadID != "" {
				return p.completeMultipartUpload(ctx, bucket, key, uploadID, req)
			}
			if _, ok := q["delete"]; ok {
				return p.deleteObjects(ctx, bucket, req)
			}
			// Not MethodNotAllowed: the gateway hands that to the CRUD engine.
			return xmlError("InvalidRequest", "POST on an object needs a sub-resource", http.StatusBadRequest), nil
		}
		if bucket != "" && key == "" {
			if _, ok := q["delete"]; ok {
				return p.deleteObjects(ctx, bucket, req)
			}
		}
		return xmlError("MethodNotAllowed", "method not allowed", http.StatusMethodNotAllowed), nil

	default:
		return xmlError("MethodNotAllowed", "method not allowed", http.StatusMethodNotAllowed), nil
	}
}

// ListResources returns all buckets as plugin resources.
func (p *S3Provider) ListResources(ctx context.Context) ([]plugin.Resource, error) {
	p.objectMu.Lock()
	defer p.objectMu.Unlock()
	buckets, err := p.metaStore.ListBuckets(defaultAccountID)
	if err != nil {
		return nil, err
	}
	resources := make([]plugin.Resource, 0, len(buckets))
	for _, b := range buckets {
		resources = append(resources, plugin.Resource{
			Type: "bucket",
			ID:   b.Name,
			Name: b.Name,
		})
	}
	return resources, nil
}

// --- XML response structs ---

type listAllMyBucketsResult struct {
	XMLName xml.Name    `xml:"ListAllMyBucketsResult"`
	Buckets []bucketXML `xml:"Buckets>Bucket"`
}

type bucketXML struct {
	Name         string `xml:"Name"`
	CreationDate string `xml:"CreationDate"`
}

type listBucketResult struct {
	XMLName        xml.Name         `xml:"ListBucketResult"`
	Name           string           `xml:"Name"`
	Prefix         string           `xml:"Prefix"`
	Marker         string           `xml:"Marker"`
	NextMarker     string           `xml:"NextMarker,omitempty"`
	Delimiter      string           `xml:"Delimiter,omitempty"`
	MaxKeys        int              `xml:"MaxKeys"`
	IsTruncated    bool             `xml:"IsTruncated"`
	Contents       []objectXML      `xml:"Contents"`
	CommonPrefixes []commonPrefixes `xml:"CommonPrefixes,omitempty"`
}

type listBucketV2Result struct {
	XMLName               xml.Name         `xml:"ListBucketResult"`
	Xmlns                 string           `xml:"xmlns,attr"`
	Name                  string           `xml:"Name"`
	Prefix                string           `xml:"Prefix"`
	Delimiter             string           `xml:"Delimiter,omitempty"`
	MaxKeys               int              `xml:"MaxKeys"`
	KeyCount              int              `xml:"KeyCount"`
	IsTruncated           bool             `xml:"IsTruncated"`
	Contents              []objectXML      `xml:"Contents"`
	CommonPrefixes        []commonPrefixes `xml:"CommonPrefixes,omitempty"`
	ContinuationToken     string           `xml:"ContinuationToken,omitempty"`
	NextContinuationToken string           `xml:"NextContinuationToken,omitempty"`
	StartAfter            string           `xml:"StartAfter,omitempty"`
}

type commonPrefixes struct {
	Prefix string `xml:"Prefix"`
}

type copyObjectResult struct {
	XMLName      xml.Name `xml:"CopyObjectResult"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
}

type objectXML struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

type errorResult struct {
	XMLName xml.Name `xml:"Error"`
	Code    string   `xml:"Code"`
	Message string   `xml:"Message"`
}

// Multipart upload XML structs

type initiateMultipartUploadResult struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	UploadID string   `xml:"UploadId"`
}

type completeMultipartUploadRequest struct {
	XMLName xml.Name              `xml:"CompleteMultipartUpload"`
	Parts   []completePartRequest `xml:"Part"`
}

type completePartRequest struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type completeMultipartUploadResult struct {
	XMLName  xml.Name `xml:"CompleteMultipartUploadResult"`
	Location string   `xml:"Location"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	ETag     string   `xml:"ETag"`
}

type listMultipartUploadsResult struct {
	XMLName xml.Name    `xml:"ListMultipartUploadsResult"`
	Bucket  string      `xml:"Bucket"`
	Uploads []uploadXML `xml:"Upload"`
}

type uploadXML struct {
	UploadID  string `xml:"UploadId"`
	Key       string `xml:"Key"`
	Initiated string `xml:"Initiated"`
}

type listPartsResult struct {
	XMLName  xml.Name  `xml:"ListPartsResult"`
	Bucket   string    `xml:"Bucket"`
	Key      string    `xml:"Key"`
	UploadID string    `xml:"UploadId"`
	Parts    []partXML `xml:"Part"`
}

type partXML struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
	Size       int64  `xml:"Size"`
}

// DeleteObjects XML structs

type deleteObjectsRequest struct {
	XMLName xml.Name            `xml:"Delete"`
	Objects []deleteObjectEntry `xml:"Object"`
}

type deleteObjectEntry struct {
	Key       string  `xml:"Key"`
	VersionID *string `xml:"VersionId"`
}

type deleteObjectsResult struct {
	XMLName xml.Name           `xml:"DeleteResult"`
	Deleted []deletedObjectXML `xml:"Deleted"`
	Errors  []deleteErrorXML   `xml:"Error"`
}

type deletedObjectXML struct {
	Key       string  `xml:"Key"`
	VersionID *string `xml:"VersionId"`
}

type deleteErrorXML struct {
	Key       string  `xml:"Key"`
	VersionID *string `xml:"VersionId"`
	Code      string  `xml:"Code"`
	Message   string  `xml:"Message"`
}

// Tagging XML structs

type taggingXML struct {
	XMLName xml.Name `xml:"Tagging"`
	TagSet  []tagXML `xml:"TagSet>Tag"`
}

type tagXML struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

// Versioning XML structs

type versioningConfigurationXML struct {
	XMLName xml.Name `xml:"VersioningConfiguration"`
	Status  string   `xml:"Status"`
}

// Location XML struct

type locationConstraintXML struct {
	XMLName xml.Name `xml:"LocationConstraint"`
	Region  string   `xml:",chardata"`
}

// --- helpers ---

// splitBucketKey splits a URL path like /bucket/key/parts into (bucket, key).
// The leading slash is stripped before splitting.
// listObjectsParams are the query parameters a bucket listing carries. Two
// operations share the endpoint — ListObjects and ListObjectsV2 — and between
// them this is the whole set.
//
// An allow-list rather than a deny-list of sub-resource names, because the two
// fail in opposite directions. A missing entry here declines a legitimate
// listing parameter, which a test catches immediately; a missing entry in a
// deny-list serves a sub-resource as a listing, which is silent and is exactly
// the defect being fixed.
var listObjectsParams = map[string]bool{
	"prefix": true, "delimiter": true, "max-keys": true, "encoding-type": true,
	"marker":      true, // ListObjects
	"list-type":   true, // ListObjectsV2
	"start-after": true, "continuation-token": true, "fetch-owner": true,
	"expected-bucket-owner": true, "optional-object-attributes": true,
}

// unhandledSubresource reports the first query parameter that is neither a
// listing parameter nor a sub-resource this provider serves, which makes the
// request an operation S3 models and DevCloud does not implement.
//
// Sub-resources the provider does serve never reach here: their branches return
// before this is called.
func unhandledSubresource(q url.Values) (string, bool) {
	names := make([]string, 0, len(q))
	for name := range q {
		if !listObjectsParams[name] && !isRequestParam(name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return "", false
	}
	// Sorted so the same request always names the same sub-resource, whatever
	// order Go walked the map in.
	sort.Strings(names)
	return names[0], true
}

func splitBucketKey(path string) (bucket, key string) {
	path = strings.TrimPrefix(path, "/")
	if path == "" {
		return "", ""
	}
	idx := strings.IndexByte(path, '/')
	if idx < 0 {
		return path, ""
	}
	return path[:idx], path[idx+1:]
}

// xmlError builds an XML error response.
func xmlError(code, message string, status int) *plugin.Response {
	body, _ := xml.Marshal(errorResult{Code: code, Message: message})
	return &plugin.Response{
		StatusCode:  status,
		ContentType: "application/xml",
		Body:        body,
	}
}

// xmlResponse marshals v into an XML response with the given status.
func xmlResponse(status int, v any) (*plugin.Response, error) {
	body, err := xml.Marshal(v)
	if err != nil {
		return nil, err
	}
	return &plugin.Response{
		StatusCode:  status,
		ContentType: "application/xml",
		Body:        body,
	}, nil
}

// generateUploadID generates a random hex string to use as an upload ID.
func generateUploadID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// multipartDir returns the directory used to store parts for an upload.
// It validates that uploadID is a safe hex string and that the resolved
// path stays within the base directory.
func (p *S3Provider) multipartDir(uploadID string) (string, error) {
	if !shared.ValidateUploadID(uploadID) {
		return "", fmt.Errorf("invalid upload id")
	}
	return p.fileStore.multipartDir(uploadID)
}

// partPath returns the path to a specific part file.
func (p *S3Provider) partPath(uploadID string, partNumber int) (string, error) {
	if !shared.ValidateUploadID(uploadID) {
		return "", fmt.Errorf("invalid upload id")
	}
	return p.fileStore.partPath(uploadID, partNumber)
}

// --- S3 operation implementations ---

func (p *S3Provider) listBuckets(_ context.Context) (*plugin.Response, error) {
	buckets, err := p.metaStore.ListBuckets(defaultAccountID)
	if err != nil {
		return nil, err
	}
	result := listAllMyBucketsResult{}
	for _, b := range buckets {
		result.Buckets = append(result.Buckets, bucketXML{
			Name:         b.Name,
			CreationDate: b.CreatedAt.UTC().Format(time.RFC3339),
		})
	}
	return xmlResponse(http.StatusOK, result)
}

func (p *S3Provider) createBucket(_ context.Context, bucket string, req *http.Request) (*plugin.Response, error) {
	body, err := io.ReadAll(io.LimitReader(req.Body, 1024*1024+1))
	if err != nil {
		return nil, err
	}
	config, err := parseDirectoryBucketConfig(bucket, body)
	if err != nil {
		return responseForS3Error(err)
	}
	info, err := p.metaStore.GetDirectoryBucket(bucket, defaultAccountID)
	if err != nil && !errors.Is(err, ErrBucketNotFound) {
		return nil, err
	}
	if info != nil || config != nil && err == nil {
		return xmlError("BucketAlreadyOwnedByYou", "bucket already exists with immutable kind", 409), nil
	}
	if config != nil {
		return p.createDirectoryBucket(bucket, *config)
	}
	if err := p.metaStore.CreateBucket(bucket, "us-east-1", defaultAccountID); err != nil {
		if errors.Is(err, ErrBucketAlreadyExists) {
			// S3 allows re-creating the same bucket by the same owner — return 200.
			return &plugin.Response{StatusCode: http.StatusOK}, nil
		}
		return nil, err
	}
	if err := p.fileStore.CreateBucketDir(defaultAccountID, bucket); err != nil {
		return nil, err
	}
	if len(body) > 0 {
		var create struct {
			Tags []tagXML `xml:"Tags>Tag"`
		}
		if err := xml.Unmarshal(body, &create); err != nil {
			return nil, err
		}
		tags := make(map[string]string, len(create.Tags))
		for _, tag := range create.Tags {
			tags[tag.Key] = tag.Value
		}
		if err := p.metaStore.PutBucketTags(bucket, defaultAccountID, tags); err != nil {
			return nil, err
		}
	}
	return &plugin.Response{StatusCode: http.StatusOK}, nil
}

func (p *S3Provider) deleteBucket(_ context.Context, bucket string) (*plugin.Response, error) {
	info, err := p.metaStore.GetDirectoryBucket(bucket, defaultAccountID)
	if err != nil {
		return responseForS3Error(err)
	}
	if info != nil {
		return p.deleteDirectoryBucket(context.Background(), bucket)
	}
	objects, err := p.metaStore.ListObjects(bucket, "", "", defaultAccountID, 1)
	if err != nil {
		return nil, err
	}
	if len(objects) > 0 {
		return xmlError("BucketNotEmpty", "The bucket you tried to delete is not empty", http.StatusConflict), nil
	}
	p.multipartMu.Lock()
	defer p.multipartMu.Unlock()
	uploads, err := p.metaStore.ListMultipartUploads(bucket, defaultAccountID)
	if err != nil {
		return nil, err
	}
	if err := p.metaStore.DeleteBucket(bucket, defaultAccountID); err != nil {
		if errors.Is(err, ErrBucketNotFound) {
			return xmlError("NoSuchBucket", fmt.Sprintf("bucket %q not found", bucket), http.StatusNotFound), nil
		}
		return nil, err
	}
	for _, upload := range uploads {
		if dir, err := p.multipartDir(upload.UploadID); err == nil {
			_ = os.RemoveAll(dir)
		}
	}
	if err := p.fileStore.DeleteBucketDir(defaultAccountID, bucket); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusNoContent}, nil
}

func (p *S3Provider) headBucket(_ context.Context, bucket string) (*plugin.Response, error) {
	buckets, err := p.metaStore.ListBuckets(defaultAccountID)
	if err != nil {
		return nil, err
	}
	for _, b := range buckets {
		if b.Name == bucket {
			return &plugin.Response{
				StatusCode: http.StatusOK,
				Headers: map[string]string{
					"x-amz-bucket-region": b.Region,
				},
			}, nil
		}
	}
	return &plugin.Response{StatusCode: http.StatusNotFound}, nil
}

func (p *S3Provider) copyObject(_ context.Context, destBucket, destKey, copySource string, headers http.Header) (*plugin.Response, error) {
	// copySource is "/<bucket>/<key>" or "<bucket>/<key>", URL-encoded. An encoded
	// "?" belongs to the key, so the version comes off first.
	copySource, version, hasVersion := strings.Cut(copySource, "?versionId=")
	if hasVersion && version != "null" {
		return xmlError("InvalidRequest", "DevCloud keeps no object versions", http.StatusBadRequest), nil
	}
	// AWS reads "+" as a space here.
	source, err := url.QueryUnescape(copySource)
	srcBucket, srcKey, ok := strings.Cut(strings.TrimPrefix(source, "/"), "/")
	if err != nil || !ok || !utf8.ValidString(source) {
		return xmlError("InvalidArgument", "invalid copy source", http.StatusBadRequest), nil
	}

	// Read source object data and metadata
	srcMeta, err := p.metaStore.GetObjectMeta(srcBucket, srcKey, defaultAccountID)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return p.noSuchKey(srcBucket, srcKey)
		}
		return nil, err
	}
	if response := copyPartConditions(headers, srcMeta); response != nil {
		return response, nil
	}
	data, err := p.fileStore.ReadObject(*srcMeta)
	if err != nil {
		return nil, err
	}

	// Write destination object
	now := time.Now()
	destMeta := ObjectMeta{
		Bucket:       destBucket,
		Key:          destKey,
		Size:         srcMeta.Size,
		ContentType:  srcMeta.ContentType,
		ETag:         srcMeta.ETag,
		AccountID:    defaultAccountID,
		LastModified: now,
		Headers:      srcMeta.Headers,
	}
	if headers.Get("x-amz-metadata-directive") == "REPLACE" {
		destMeta.ContentType = contentTypeFromRequest(headers)
		if destMeta.Headers, err = headersFromRequest(headers); err != nil {
			return responseForS3Error(err)
		}
	} else {
		// S3 never copies the redirect.
		delete(destMeta.Headers, redirectHeader)
		if redirect := headers.Get(redirectHeader); redirect != "" {
			if destMeta.Headers == nil {
				destMeta.Headers = objectHeaders{}
			}
			destMeta.Headers[redirectHeader] = redirect
		}
	}
	if headers.Get("x-amz-tagging-directive") == "REPLACE" {
		destMeta.Tags, err = tagsFromHeader(headers.Get(taggingHeader))
	} else {
		destMeta.Tags, err = p.metaStore.GetObjectTags(srcBucket, srcKey, defaultAccountID)
	}
	if err != nil {
		return responseForS3Error(err)
	}
	if err := p.storeObjectWithMetadata(destMeta, data, headers); err != nil {
		return responseForS3Error(err)
	}

	p.emitS3Event(context.Background(), destBucket, destKey, destMeta.Size, "ObjectCreated:Copy")

	result := copyObjectResult{
		LastModified: now.UTC().Format(time.RFC3339),
		ETag:         srcMeta.ETag,
	}
	return xmlResponse(http.StatusOK, result)
}

func (p *S3Provider) putObject(_ context.Context, bucket, key string, req *http.Request) (*plugin.Response, error) {
	data, err := readBody(req)
	if err != nil {
		return nil, err
	}

	headers, err := headersFromRequest(req.Header)
	if err != nil {
		return responseForS3Error(err)
	}

	tags, err := tagsFromHeader(req.Header.Get(taggingHeader))
	if err != nil {
		return responseForS3Error(err)
	}

	sum := md5.Sum(data)
	etag := fmt.Sprintf("\"%x\"", sum)

	meta := ObjectMeta{
		Bucket:       bucket,
		Key:          key,
		Size:         int64(len(data)),
		ContentType:  contentTypeFromRequest(req.Header),
		ETag:         etag,
		AccountID:    defaultAccountID,
		LastModified: time.Now(),
		Headers:      headers,
		Tags:         tags,
	}
	if err := p.storeObjectWithMetadata(meta, data, req.Header); err != nil {
		return responseForS3Error(err)
	}

	p.emitS3Event(context.Background(), bucket, key, int64(len(data)), "ObjectCreated:Put")

	return &plugin.Response{
		StatusCode: http.StatusOK,
		Headers:    map[string]string{"ETag": etag},
	}, nil
}

// noSuchKey answers for an object that does not exist, or whose bucket does not.
func (p *S3Provider) noSuchKey(bucket, key string) (*plugin.Response, error) {
	if _, err := p.metaStore.GetBucketInfo(bucket, defaultAccountID); err != nil {
		return responseForS3Error(err)
	}
	return xmlError("NoSuchKey", fmt.Sprintf("key %q not found", key), http.StatusNotFound), nil
}

// readObject serves GetObject and HeadObject. A HEAD response has the headers of
// the GET, without the body.
func (p *S3Provider) readObject(_ context.Context, bucket, key string, req *http.Request) (*plugin.Response, error) {
	meta, err := p.metaStore.GetObjectMeta(bucket, key, defaultAccountID)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return p.noSuchKey(bucket, key)
		}
		return nil, err
	}

	response := &plugin.Response{
		StatusCode:  http.StatusOK,
		ContentType: meta.ContentType,
		Headers: map[string]string{
			"Accept-Ranges": "bytes",
			"ETag":          meta.ETag,
			"Last-Modified": meta.LastModified.UTC().Format(http.TimeFormat),
		},
	}
	maps.Copy(response.Headers, meta.Headers)
	if err := overrideHeaders(response, req.URL.Query()); err != nil {
		return responseForS3Error(err)
	}
	switch readCondition(req.Header, meta) {
	case http.StatusPreconditionFailed:
		return xmlError("PreconditionFailed", "At least one of the preconditions you specified did not hold.", http.StatusPreconditionFailed), nil
	case http.StatusNotModified:
		response.StatusCode = http.StatusNotModified
		return response, nil
	}

	// shortcut: the parts of a completed upload are not recorded, so every object
	// has one part, record them if a client needs to download by part number.
	if part := req.URL.Query().Get("partNumber"); part != "" && part != "1" {
		return xmlError("InvalidPartNumber", "The requested partnumber is not satisfiable", http.StatusRequestedRangeNotSatisfiable), nil
	}
	rangeHeader := req.Header.Get("Range")
	if v := req.Header.Get("If-Range"); v != "" && v != meta.ETag && v != response.Headers["Last-Modified"] {
		rangeHeader = ""
	}
	start, length, partial, err := byteRange(rangeHeader, meta.Size)
	if err != nil {
		return responseForS3Error(err)
	}
	if partial {
		response.StatusCode = http.StatusPartialContent
		response.Headers["Content-Range"] = fmt.Sprintf("bytes %d-%d/%d", start, start+length-1, meta.Size)
	}
	response.Headers["Content-Length"] = strconv.FormatInt(length, 10)
	if status, expiresAt, err := p.metaStore.GetObjectRestore(bucket, key, defaultAccountID); err == nil && status != "" {
		response.Headers["x-amz-restore"] = fmt.Sprintf(`%s, expiry-date="%s"`, status, expiresAt.UTC().Format(time.RFC1123))
	}

	if req.Method == http.MethodGet {
		response.Body, err = p.fileStore.ReadObjectRange(*meta, start, length)
		return response, err
	}
	info, err := p.metaStore.GetDirectoryBucket(bucket, defaultAccountID)
	if err != nil && !errors.Is(err, ErrBucketNotFound) {
		return nil, err
	}
	if info != nil {
		response.Headers["x-amz-storage-class"] = "EXPRESS_ONEZONE"
	}
	return response, nil
}

func (p *S3Provider) deleteObject(_ context.Context, bucket, key string) (*plugin.Response, error) {
	if _, err := p.metaStore.GetBucketInfo(bucket, defaultAccountID); err != nil {
		return responseForS3Error(err)
	}
	if err := p.removeObject(bucket, key); err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return &plugin.Response{StatusCode: http.StatusNoContent}, nil
		}
		return nil, err
	}
	p.emitS3Event(context.Background(), bucket, key, 0, "ObjectRemoved:Delete")
	return &plugin.Response{StatusCode: http.StatusNoContent}, nil
}

func (p *S3Provider) listObjects(_ context.Context, bucket string, q url.Values) (*plugin.Response, error) {
	marker := q.Get("marker")
	page, err := p.listPage(bucket, marker, q)
	if err != nil {
		return responseForS3Error(err)
	}
	result := listBucketResult{
		Name:           bucket,
		Prefix:         q.Get("prefix"),
		Marker:         marker,
		Delimiter:      q.Get("delimiter"),
		MaxKeys:        page.maxKeys,
		IsTruncated:    page.next != "",
		Contents:       page.contents,
		CommonPrefixes: page.prefixes,
	}
	// S3 leaves NextMarker out without a delimiter: the last key does the same.
	if result.Delimiter != "" {
		result.NextMarker = page.next
	}
	return xmlResponse(http.StatusOK, result)
}

// objectPage is one page of a bucket listing.
type objectPage struct {
	contents []objectXML
	prefixes []commonPrefixes
	maxKeys  int
	next     string // last entry of a page that others follow, or ""
}

// listPage returns the keys, and the groups of keys that the delimiter makes,
// that sort after the given key or group.
func (p *S3Provider) listPage(bucket, after string, q url.Values) (*objectPage, error) {
	page := &objectPage{maxKeys: 1000}
	if s := q.Get("max-keys"); s != "" {
		n, err := strconv.ParseInt(s, 10, 32)
		if err != nil || n < 0 {
			return nil, s3Error("InvalidArgument", http.StatusBadRequest, "Argument max-keys must be an integer between 0 and 2147483647")
		}
		page.maxKeys = min(int(n), page.maxKeys)
	}
	if _, err := p.metaStore.GetBucketInfo(bucket, defaultAccountID); err != nil {
		return nil, err
	}
	if page.maxKeys == 0 {
		return page, nil
	}

	// One key past the page shows whether it is truncated. Grouping by delimiter
	// can fold any number of keys into one entry, so it needs them all.
	prefix, delimiter := q.Get("prefix"), q.Get("delimiter")
	limit := page.maxKeys + 1
	if delimiter != "" {
		limit = 0
	}
	objects, err := p.metaStore.ListObjects(bucket, prefix, after, defaultAccountID, limit)
	if err != nil {
		return nil, err
	}

	last := after
	for _, o := range objects {
		entry, group := o.Key, false
		if delimiter != "" {
			rest := strings.TrimPrefix(o.Key, prefix)
			if idx := strings.Index(rest, delimiter); idx >= 0 {
				entry, group = prefix+rest[:idx+len(delimiter)], true
			}
		}
		// Keys are sorted, so this group is on the page or on an earlier one.
		if group && entry <= last {
			continue
		}
		if len(page.contents)+len(page.prefixes) == page.maxKeys {
			page.next = last
			break
		}
		if group {
			page.prefixes = append(page.prefixes, commonPrefixes{Prefix: entry})
		} else {
			page.contents = append(page.contents, objectXML{
				Key:          o.Key,
				LastModified: o.LastModified.UTC().Format(time.RFC3339),
				ETag:         o.ETag,
				Size:         o.Size,
			})
		}
		last = entry
	}
	return page, nil
}

// --- Task 9: ListObjectsV2 ---

func (p *S3Provider) listObjectsV2(_ context.Context, bucket string, q url.Values) (*plugin.Response, error) {
	// continuation-token takes precedence over start-after
	continuationToken, startAfter := q.Get("continuation-token"), q.Get("start-after")
	page, err := p.listPage(bucket, cmp.Or(continuationToken, startAfter), q)
	if err != nil {
		return responseForS3Error(err)
	}
	return xmlResponse(http.StatusOK, listBucketV2Result{
		Xmlns:                 "http://s3.amazonaws.com/doc/2006-03-01/",
		Name:                  bucket,
		Prefix:                q.Get("prefix"),
		Delimiter:             q.Get("delimiter"),
		MaxKeys:               page.maxKeys,
		KeyCount:              len(page.contents) + len(page.prefixes),
		IsTruncated:           page.next != "",
		Contents:              page.contents,
		CommonPrefixes:        page.prefixes,
		ContinuationToken:     continuationToken,
		NextContinuationToken: page.next,
		StartAfter:            startAfter,
	})
}

// --- Task 10: Multipart Upload ---

func (p *S3Provider) createMultipartUpload(_ context.Context, bucket, key string, req *http.Request) (*plugin.Response, error) {
	if _, err := p.metaStore.GetBucketInfo(bucket, defaultAccountID); err != nil {
		return responseForS3Error(err)
	}
	headers, err := headersFromRequest(req.Header)
	if err != nil {
		return responseForS3Error(err)
	}
	if tagging := req.Header.Get(taggingHeader); tagging != "" {
		if _, err := tagsFromHeader(tagging); err != nil {
			return responseForS3Error(err)
		}
		headers[taggingHeader] = tagging // until completion
	}
	uploadID, err := generateUploadID()
	if err != nil {
		return nil, err
	}
	if err := p.metaStore.CreateMultipartUpload(uploadID, bucket, key, defaultAccountID, contentTypeFromRequest(req.Header), headers); err != nil {
		return nil, err
	}
	// Create directory for parts
	dir, err := p.multipartDir(uploadID)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	result := initiateMultipartUploadResult{
		Bucket:   bucket,
		Key:      key,
		UploadID: uploadID,
	}
	return xmlResponse(http.StatusOK, result)
}

func (p *S3Provider) uploadPart(_ context.Context, bucket, key, uploadID, partNumberStr string, req *http.Request) (*plugin.Response, error) {
	partNumber, err := strconv.Atoi(partNumberStr)
	if err != nil || partNumber < 1 {
		return xmlError("InvalidArgument", "invalid part number", http.StatusBadRequest), nil
	}
	if !shared.ValidateUploadID(uploadID) {
		return xmlError("InvalidArgument", "invalid uploadId", http.StatusBadRequest), nil
	}

	if _, err := p.multipartUploadForRequest(bucket, key, uploadID); err != nil {
		if errors.Is(err, ErrUploadNotFound) {
			return xmlError("NoSuchUpload", "upload not found", http.StatusNotFound), nil
		}
		return nil, err
	}

	data, err := readBody(req)
	if err != nil {
		return nil, err
	}

	etag, err := p.storeMultipartPart(uploadID, partNumber, data)
	if err != nil {
		return nil, err
	}

	return &plugin.Response{
		StatusCode: http.StatusOK,
		Headers:    map[string]string{"ETag": etag},
	}, nil
}

func (p *S3Provider) completeMultipartUpload(_ context.Context, bucket, key, uploadID string, req *http.Request) (*plugin.Response, error) {
	p.multipartMu.Lock()
	defer p.multipartMu.Unlock()
	if !shared.ValidateUploadID(uploadID) {
		return xmlError("NoSuchUpload", "upload not found", http.StatusNotFound), nil
	}

	upload, err := p.multipartUploadForRequest(bucket, key, uploadID)
	if err != nil {
		if errors.Is(err, ErrUploadNotFound) {
			if _, err := p.metaStore.GetBucketInfo(bucket, defaultAccountID); err != nil {
				return responseForS3Error(err)
			}
			return xmlError("NoSuchUpload", "upload not found", http.StatusNotFound), nil
		}
		return nil, err
	}
	uploadID = upload.UploadID

	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}

	var completeReq completeMultipartUploadRequest
	if err := xml.Unmarshal(body, &completeReq); err != nil || len(completeReq.Parts) == 0 {
		return xmlError("MalformedXML", "The XML you provided was not well-formed or did not validate against our published schema", http.StatusBadRequest), nil
	}
	stored, err := p.metaStore.ListUploadParts(uploadID)
	if err != nil {
		return nil, err
	}
	etags := make(map[int]string, len(stored))
	for _, part := range stored {
		etags[part.PartNumber] = quoteETag(part.ETag)
	}
	for i, part := range completeReq.Parts {
		if i > 0 && part.PartNumber <= completeReq.Parts[i-1].PartNumber {
			return xmlError("InvalidPartOrder", "The list of parts was not in ascending order. Parts must be ordered by part number.", http.StatusBadRequest), nil
		}
	}

	// Concatenate parts
	var buf bytes.Buffer
	for _, part := range completeReq.Parts {
		if etag, ok := etags[part.PartNumber]; !ok || etag != quoteETag(part.ETag) {
			return xmlError("InvalidPart", fmt.Sprintf("part %d was not uploaded, or its ETag is different", part.PartNumber), http.StatusBadRequest), nil
		}
		partFile, err := p.partPath(uploadID, part.PartNumber)
		if err != nil {
			return xmlError("InvalidPart", fmt.Sprintf("part %d invalid", part.PartNumber), http.StatusBadRequest), nil
		}
		data, err := os.ReadFile(partFile)
		if err != nil {
			return xmlError("InvalidPart", fmt.Sprintf("part %d not found", part.PartNumber), http.StatusBadRequest), nil
		}
		buf.Write(data)
	}

	finalData := buf.Bytes()
	sum := md5.Sum(finalData)
	etag := fmt.Sprintf("\"%x\"", sum)

	tags, err := tagsFromHeader(upload.Headers[taggingHeader])
	if err != nil {
		return responseForS3Error(err)
	}
	delete(upload.Headers, taggingHeader)

	meta := ObjectMeta{
		Bucket:       bucket,
		Key:          key,
		Size:         int64(len(finalData)),
		ContentType:  upload.ContentType,
		ETag:         etag,
		AccountID:    defaultAccountID,
		LastModified: time.Now(),
		Headers:      upload.Headers,
		Tags:         tags,
	}
	if err := p.storeObjectWithMetadata(meta, finalData, req.Header); err != nil {
		return responseForS3Error(err)
	}

	// Clean up parts directory
	if dir, err := p.multipartDir(uploadID); err == nil {
		_ = os.RemoveAll(dir)
	}

	// Remove upload from metadata
	if err := p.metaStore.DeleteMultipartUpload(uploadID); err != nil {
		return nil, err
	}

	p.emitS3Event(context.Background(), bucket, key, int64(len(finalData)), "ObjectCreated:CompleteMultipartUpload")

	result := completeMultipartUploadResult{
		Location: fmt.Sprintf("/%s/%s", bucket, key),
		Bucket:   bucket,
		Key:      key,
		ETag:     etag,
	}
	return xmlResponse(http.StatusOK, result)
}

func (p *S3Provider) abortMultipartUpload(_ context.Context, bucket, key, uploadID string) (*plugin.Response, error) {
	p.multipartMu.Lock()
	defer p.multipartMu.Unlock()
	if !shared.ValidateUploadID(uploadID) {
		return xmlError("InvalidRequest", "invalid uploadId", http.StatusBadRequest), nil
	}
	upload, err := p.multipartUploadForRequest(bucket, key, uploadID)
	if err != nil {
		if errors.Is(err, ErrUploadNotFound) {
			return xmlError("NoSuchUpload", "upload not found", http.StatusNotFound), nil
		}
		return nil, err
	}
	uploadID = upload.UploadID

	// Delete part files
	if dir, err := p.multipartDir(uploadID); err == nil {
		_ = os.RemoveAll(dir)
	}

	if err := p.metaStore.DeleteMultipartUpload(uploadID); err != nil {
		return nil, err
	}

	return &plugin.Response{StatusCode: http.StatusNoContent}, nil
}

func (p *S3Provider) listMultipartUploads(_ context.Context, bucket string) (*plugin.Response, error) {
	if _, err := p.metaStore.GetBucketInfo(bucket, defaultAccountID); err != nil {
		return responseForS3Error(err)
	}
	uploads, err := p.metaStore.ListMultipartUploads(bucket, defaultAccountID)
	if err != nil {
		return nil, err
	}
	result := listMultipartUploadsResult{Bucket: bucket}
	for _, u := range uploads {
		result.Uploads = append(result.Uploads, uploadXML{
			UploadID:  u.UploadID,
			Key:       u.Key,
			Initiated: u.CreatedAt.UTC().Format(time.RFC3339),
		})
	}
	return xmlResponse(http.StatusOK, result)
}

func (p *S3Provider) listParts(_ context.Context, bucket, key, uploadID string) (*plugin.Response, error) {
	p.multipartMu.Lock()
	defer p.multipartMu.Unlock()
	if !shared.ValidateUploadID(uploadID) {
		return xmlError("InvalidArgument", "invalid uploadId", http.StatusBadRequest), nil
	}
	if _, err := p.multipartUploadForRequest(bucket, key, uploadID); err != nil {
		if errors.Is(err, ErrUploadNotFound) {
			return xmlError("NoSuchUpload", "upload not found", http.StatusNotFound), nil
		}
		return nil, err
	}
	parts, err := p.metaStore.ListUploadParts(uploadID)
	if err != nil {
		return nil, err
	}
	result := listPartsResult{
		Bucket:   bucket,
		Key:      key,
		UploadID: uploadID,
	}
	for _, p := range parts {
		result.Parts = append(result.Parts, partXML{
			PartNumber: p.PartNumber,
			ETag:       p.ETag,
			Size:       p.Size,
		})
	}
	return xmlResponse(http.StatusOK, result)
}

// --- Task 11: DeleteObjects ---

func (p *S3Provider) deleteObjects(_ context.Context, bucket string, req *http.Request) (*plugin.Response, error) {
	if _, err := p.metaStore.GetBucketInfo(bucket, defaultAccountID); err != nil {
		return responseForS3Error(err)
	}
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}

	var delReq deleteObjectsRequest
	if err := xml.Unmarshal(body, &delReq); err != nil {
		return xmlError("MalformedXML", "malformed XML in request", http.StatusBadRequest), nil
	}

	result := deleteObjectsResult{}
	for _, obj := range delReq.Objects {
		if obj.VersionID != nil && checkVersionID(*obj.VersionID) != nil {
			result.Errors = append(result.Errors, deleteErrorXML{obj.Key, obj.VersionID, "InvalidArgument", invalidVersion})
			continue
		}
		err := p.removeObject(bucket, obj.Key)
		if err != nil && !errors.Is(err, ErrObjectNotFound) {
			return nil, err
		}
		if err == nil {
			p.emitS3Event(context.Background(), bucket, obj.Key, 0, "ObjectRemoved:Delete")
		}
		result.Deleted = append(result.Deleted, deletedObjectXML(obj))
	}

	return xmlResponse(http.StatusOK, result)
}

// --- Task 12: Bucket Configuration ---

func (p *S3Provider) getBucketPolicy(_ context.Context, bucket string) (*plugin.Response, error) {
	policy, err := p.metaStore.GetBucketPolicy(bucket, defaultAccountID)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return xmlError("NoSuchBucketPolicy", "no policy for bucket", http.StatusNotFound), nil
		}
		return nil, err
	}
	return &plugin.Response{
		StatusCode:  http.StatusOK,
		ContentType: "application/json",
		Body:        []byte(policy),
	}, nil
}

func (p *S3Provider) putBucketPolicy(_ context.Context, bucket string, req *http.Request) (*plugin.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	if err := p.metaStore.PutBucketPolicy(bucket, defaultAccountID, string(body)); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusNoContent}, nil
}

func (p *S3Provider) deleteBucketPolicy(_ context.Context, bucket string) (*plugin.Response, error) {
	if err := p.metaStore.DeleteBucketPolicy(bucket, defaultAccountID); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusNoContent}, nil
}

func (p *S3Provider) getBucketLocation(_ context.Context, _ string) (*plugin.Response, error) {
	result := locationConstraintXML{Region: "us-east-1"}
	return xmlResponse(http.StatusOK, result)
}

func (p *S3Provider) getBucketVersioning(_ context.Context, bucket string) (*plugin.Response, error) {
	status, err := p.metaStore.GetBucketVersioning(bucket, defaultAccountID)
	if err != nil {
		return nil, err
	}
	result := versioningConfigurationXML{Status: status}
	return xmlResponse(http.StatusOK, result)
}

func (p *S3Provider) putBucketVersioning(_ context.Context, bucket string, req *http.Request) (*plugin.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	var cfg versioningConfigurationXML
	if err := xml.Unmarshal(body, &cfg); err != nil {
		return xmlError("MalformedXML", "malformed XML", http.StatusBadRequest), nil
	}
	if err := p.metaStore.PutBucketVersioning(bucket, defaultAccountID, cfg.Status); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusOK}, nil
}

func (p *S3Provider) getBucketCors(_ context.Context, bucket string) (*plugin.Response, error) {
	corsXML, err := p.metaStore.GetBucketCors(bucket, defaultAccountID)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return xmlError("NoSuchCORSConfiguration", "no CORS configuration for bucket", http.StatusNotFound), nil
		}
		return nil, err
	}
	return &plugin.Response{
		StatusCode:  http.StatusOK,
		ContentType: "application/xml",
		Body:        []byte(corsXML),
	}, nil
}

func (p *S3Provider) putBucketCors(_ context.Context, bucket string, req *http.Request) (*plugin.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	if err := p.metaStore.PutBucketCors(bucket, defaultAccountID, string(body)); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusOK}, nil
}

func (p *S3Provider) deleteBucketCors(_ context.Context, bucket string) (*plugin.Response, error) {
	if err := p.metaStore.DeleteBucketCors(bucket, defaultAccountID); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusNoContent}, nil
}

// --- Task 13: Tagging ---

func parseTags(body []byte) (map[string]string, error) {
	var t taggingXML
	if err := xml.Unmarshal(body, &t); err != nil {
		return nil, err
	}
	tags := make(map[string]string, len(t.TagSet))
	for _, tag := range t.TagSet {
		tags[tag.Key] = tag.Value
	}
	return tags, nil
}

func tagsToXML(tags map[string]string) ([]byte, error) {
	t := taggingXML{}
	for k, v := range tags {
		t.TagSet = append(t.TagSet, tagXML{Key: k, Value: v})
	}
	// Sort for deterministic output
	sort.Slice(t.TagSet, func(i, j int) bool { return t.TagSet[i].Key < t.TagSet[j].Key })
	return xml.Marshal(t)
}

func (p *S3Provider) getBucketTagging(_ context.Context, bucket string) (*plugin.Response, error) {
	tags, err := p.metaStore.GetBucketTags(bucket, defaultAccountID)
	if err != nil {
		return nil, err
	}
	body, err := tagsToXML(tags)
	if err != nil {
		return nil, err
	}
	return &plugin.Response{
		StatusCode:  http.StatusOK,
		ContentType: "application/xml",
		Body:        body,
	}, nil
}

func (p *S3Provider) putBucketTagging(_ context.Context, bucket string, req *http.Request) (*plugin.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	tags, err := parseTags(body)
	if err != nil {
		return xmlError("MalformedXML", "malformed XML", http.StatusBadRequest), nil
	}
	if err := p.metaStore.PutBucketTags(bucket, defaultAccountID, tags); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusNoContent}, nil
}

func (p *S3Provider) deleteBucketTagging(_ context.Context, bucket string) (*plugin.Response, error) {
	if err := p.metaStore.DeleteBucketTags(bucket, defaultAccountID); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusNoContent}, nil
}

func (p *S3Provider) getObjectTagging(_ context.Context, bucket, key string) (*plugin.Response, error) {
	tags, err := p.metaStore.GetObjectTags(bucket, key, defaultAccountID)
	if err != nil {
		return nil, err
	}
	body, err := tagsToXML(tags)
	if err != nil {
		return nil, err
	}
	return &plugin.Response{
		StatusCode:  http.StatusOK,
		ContentType: "application/xml",
		Body:        body,
	}, nil
}

func (p *S3Provider) putObjectTagging(_ context.Context, bucket, key string, req *http.Request) (*plugin.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	tags, err := parseTags(body)
	if err != nil {
		return xmlError("MalformedXML", "malformed XML", http.StatusBadRequest), nil
	}
	if err := p.metaStore.PutObjectTags(bucket, key, defaultAccountID, tags); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusOK}, nil
}

func (p *S3Provider) deleteObjectTagging(_ context.Context, bucket, key string) (*plugin.Response, error) {
	if err := p.metaStore.DeleteObjectTags(bucket, key, defaultAccountID); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusNoContent}, nil
}

// --- Task 14: ACL & Notifications ---

const defaultACLXML = `<AccessControlPolicy><Owner><ID>default-owner</ID><DisplayName>default-owner</DisplayName></Owner><AccessControlList><Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>default-owner</ID><DisplayName>default-owner</DisplayName></Grantee><Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>`

func (p *S3Provider) getBucketACL(_ context.Context, bucket string) (*plugin.Response, error) {
	aclXML, err := p.metaStore.GetBucketACL(bucket, defaultAccountID)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			// Return canned full-control ACL
			return &plugin.Response{
				StatusCode:  http.StatusOK,
				ContentType: "application/xml",
				Body:        []byte(defaultACLXML),
			}, nil
		}
		return nil, err
	}
	return &plugin.Response{
		StatusCode:  http.StatusOK,
		ContentType: "application/xml",
		Body:        []byte(aclXML),
	}, nil
}

func (p *S3Provider) putBucketACL(_ context.Context, bucket string, req *http.Request) (*plugin.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	if err := p.metaStore.PutBucketACL(bucket, defaultAccountID, string(body)); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusOK}, nil
}

func (p *S3Provider) getBucketNotification(_ context.Context, bucket string) (*plugin.Response, error) {
	configXML, err := p.metaStore.GetBucketNotification(bucket, defaultAccountID)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return &plugin.Response{
				StatusCode:  http.StatusOK,
				ContentType: "application/xml",
				Body:        []byte(`<NotificationConfiguration/>`),
			}, nil
		}
		return nil, err
	}
	return &plugin.Response{
		StatusCode:  http.StatusOK,
		ContentType: "application/xml",
		Body:        []byte(configXML),
	}, nil
}

func (p *S3Provider) putBucketNotification(_ context.Context, bucket string, req *http.Request) (*plugin.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	if err := p.metaStore.PutBucketNotification(bucket, defaultAccountID, string(body)); err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: http.StatusOK}, nil
}

func init() {
	plugin.DefaultRegistry.Register("s3", func() plugin.ServicePlugin {
		return &S3Provider{}
	})
}
