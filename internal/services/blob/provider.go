// SPDX-License-Identifier: Apache-2.0

package blob

import (
	"cmp"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/skyoo2003/devcloud/internal/auth"
	generated "github.com/skyoo2003/devcloud/internal/generated/blob"
	"github.com/skyoo2003/devcloud/internal/plugin"
)

// Provider implements the Azure Blob Storage service.
type Provider struct {
	generated.BaseProvider
	dataDir string
	store   *FileStore
}

func (p *Provider) ServiceID() string             { return "blob" }
func (p *Provider) ServiceName() string           { return "Azure Blob Storage" }
func (p *Provider) Protocol() plugin.ProtocolType { return plugin.ProtocolRESTXML }
func (p *Provider) Provider() string              { return "azure" }

func (p *Provider) Init(cfg plugin.PluginConfig) error {
	p.dataDir = cfg.DataDir
	if p.dataDir == "" {
		p.dataDir = "./data/blob"
	}
	p.store = NewFileStore(p.dataDir)
	return p.store.Clean()
}

func (p *Provider) Shutdown(ctx context.Context) error {
	return nil
}

func extractMetadata(h http.Header) map[string]string {
	meta := make(map[string]string)
	for k, vv := range h {
		lower := strings.ToLower(k)
		if strings.HasPrefix(lower, "x-ms-meta-") && len(vv) > 0 {
			metaKey := strings.TrimPrefix(lower, "x-ms-meta-")
			meta[metaKey] = vv[0]
		}
	}
	return meta
}

func writeMetadataHeaders(headers map[string]string, meta map[string]string) {
	for k, v := range meta {
		headers["x-ms-meta-"+strings.ToLower(k)] = v
	}
}

func randomRequestID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (p *Provider) reply(req *http.Request, status int, headers map[string]string, body []byte) *plugin.Response {
	if headers == nil {
		headers = make(map[string]string)
	}
	headers["x-ms-request-id"] = randomRequestID()
	version := req.Header.Get("x-ms-version")
	if version == "" {
		version = "2023-11-03"
	}
	headers["x-ms-version"] = version
	headers["Date"] = time.Now().UTC().Format(http.TimeFormat)

	ct := headers["Content-Type"]
	if ct == "" {
		ct = "application/octet-stream"
	}
	return &plugin.Response{
		StatusCode:  status,
		Headers:     headers,
		Body:        body,
		ContentType: ct,
	}
}

func (p *Provider) errorReply(req *http.Request, status int, code, message string) *plugin.Response {
	headers := map[string]string{
		"x-ms-error-code": code,
		"Content-Type":    "application/xml",
		"x-ms-request-id": randomRequestID(),
		"Date":            time.Now().UTC().Format(http.TimeFormat),
	}
	version := req.Header.Get("x-ms-version")
	if version == "" {
		version = "2023-11-03"
	}
	headers["x-ms-version"] = version

	body := fmt.Sprintf("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<Error><Code>%s</Code><Message>%s\nRequestId:%s\nTime:%s</Message></Error>",
		code, message, headers["x-ms-request-id"], time.Now().UTC().Format(time.RFC3339Nano))

	return &plugin.Response{
		StatusCode:  status,
		Headers:     headers,
		Body:        []byte(body),
		ContentType: "application/xml",
	}
}

// refine tells apart the operations that share a route.
func refine(op string, req *http.Request) string {
	comp := strings.Join(req.URL.Query()["comp"], ",")
	switch {
	case op == "PutBlob" && comp == "properties":
		return "SetBlobProperties"
	case op == "PutBlob" && comp == "appendblock":
		return "AppendBlock"
	case op == "PutBlob" && comp == "" && req.Header.Get("x-ms-copy-source") != "" && req.Header.Get("x-ms-blob-type") == "":
		return "CopyBlob" // with a blob type it is Put Blob From URL
	case (op == "GetBlob" || op == "GetBlobProperties") && comp == "metadata":
		return "GetBlobMetadata"
	}
	return op
}

// conditions reads the conditional headers, whose names start with prefix.
func conditions(h http.Header, prefix string) (Conditions, error) {
	c := Conditions{IfMatch: h.Get(prefix + "If-Match"), IfNoneMatch: h.Get(prefix + "If-None-Match")}
	var errs [2]error
	if v := h.Get(prefix + "If-Modified-Since"); v != "" {
		c.IfModifiedSince, errs[0] = http.ParseTime(v)
	}
	if v := h.Get(prefix + "If-Unmodified-Since"); v != "" {
		c.IfUnmodifiedSince, errs[1] = http.ParseTime(v)
	}
	return c, errors.Join(errs[:]...)
}

func requestProperties(h http.Header) Properties {
	return Properties{
		ContentType:        h.Get("x-ms-blob-content-type"),
		MD5:                h.Get("x-ms-blob-content-md5"),
		CacheControl:       h.Get("x-ms-blob-cache-control"),
		ContentEncoding:    h.Get("x-ms-blob-content-encoding"),
		ContentLanguage:    h.Get("x-ms-blob-content-language"),
		ContentDisposition: h.Get("x-ms-blob-content-disposition"),
	}
}

// base64MD5 converts the MD5 that DevCloud computed to the form that clients read.
func base64MD5(md5 string) string {
	if raw, err := hex.DecodeString(md5); err == nil && len(raw) == 16 {
		return base64.StdEncoding.EncodeToString(raw)
	}
	return md5
}

func blobHeaders(info *BlobInfo) map[string]string {
	headers := map[string]string{
		"Content-Type":          info.ContentType,
		"Content-Length":        strconv.FormatInt(info.Size, 10),
		"ETag":                  info.ETag,
		"Last-Modified":         info.LastModified.Format(http.TimeFormat),
		"x-ms-blob-type":        info.blobType(),
		"x-ms-lease-status":     "unlocked",
		"x-ms-lease-state":      "available",
		"x-ms-server-encrypted": "true",
		"x-ms-creation-time":    info.CreatedAt.Format(http.TimeFormat),
	}
	for name, value := range map[string]string{
		"Content-MD5":         base64MD5(info.MD5),
		"Cache-Control":       info.CacheControl,
		"Content-Encoding":    info.ContentEncoding,
		"Content-Language":    info.ContentLanguage,
		"Content-Disposition": info.ContentDisposition,
	} {
		if value != "" {
			headers[name] = value
		}
	}
	if info.isAppend() {
		headers["x-ms-blob-committed-block-count"] = strconv.Itoa(info.Blocks)
	} else {
		headers["x-ms-access-tier"] = "Hot"
	}
	if info.Copy != nil {
		headers["x-ms-copy-id"] = info.Copy.ID
		headers["x-ms-copy-status"] = "success"
		headers["x-ms-copy-source"] = info.Copy.Source
		headers["x-ms-copy-progress"] = fmt.Sprintf("%d/%d", info.Size, info.Size)
		headers["x-ms-copy-completion-time"] = info.Copy.Completed.Format(http.TimeFormat)
	}
	writeMetadataHeaders(headers, info.Metadata)
	return headers
}

// storeError is the reply for an error of the store.
func (p *Provider) storeError(req *http.Request, err error) *plugin.Response {
	for _, e := range []struct {
		err           error
		status        int
		code, message string
	}{
		{ErrContainerNotFound, 404, "ContainerNotFound", "The specified container does not exist."},
		{ErrBlobNotFound, 404, "BlobNotFound", "The specified blob does not exist."},
		{ErrBlobAlreadyExists, 409, "BlobAlreadyExists", "The specified blob already exists."},
		{ErrInvalidBlobType, 409, "InvalidBlobType", "The blob type is invalid for this operation."},
		{ErrTooManyBlocks, 409, "BlockCountExceedsLimit", "The committed block count cannot exceed the maximum limit of 50,000 blocks."},
		{ErrConditionNotMet, 412, "ConditionNotMet", "The condition specified in the conditional header(s) was not met."},
		{ErrSourceConditionNotMet, 412, "SourceConditionNotMet", "The source condition specified using HTTP conditional header(s) is not met."},
		{ErrAppendPosition, 412, "AppendPositionConditionNotMet", "The append position condition specified was not met."},
		{ErrMaxBlobSize, 412, "MaxBlobSizeConditionNotMet", "The max blob size condition specified was not met."},
		{ErrInvalidName, 400, "InvalidResourceName", "The specified resource name contains invalid characters."},
		{ErrInvalidBlock, 400, "InvalidBlockList", "The specified block list is invalid."},
	} {
		if errors.Is(err, e.err) {
			return p.errorReply(req, e.status, e.code, e.message)
		}
	}
	if errors.Is(err, ErrNotModified) {
		return p.reply(req, http.StatusNotModified, map[string]string{"x-ms-error-code": "ConditionNotMet"}, nil)
	}
	return p.errorReply(req, http.StatusInternalServerError, "InternalError", err.Error())
}

// unsupported returns the error for a request that asks for more than op does.
// The router matches the path alone when it does not know comp, so without this
// check any unknown PUT is a Put Blob that replaces the blob with its body.
func unsupported(op string, req *http.Request) (code, message string) {
	query := req.URL.Query()
	comp := strings.Join(query["comp"], ",")
	switch op {
	case "PutBlob", "DeleteBlob", "GetBlob", "GetBlobProperties", "CreateContainer", "DeleteContainer":
		if comp != "" {
			return "UnsupportedQueryParameter", "DevCloud does not support this value of the comp query parameter."
		}
	}
	for _, name := range []string{"snapshot", "versionid", "deletetype"} {
		if query.Has(name) {
			return "UnsupportedQueryParameter", "DevCloud does not keep snapshots or versions of a blob."
		}
	}
	for _, name := range []string{"x-ms-copy-source", "x-ms-structured-body", "x-ms-if-tags", "x-ms-source-if-tags", "x-ms-seal-blob"} {
		if req.Header.Get(name) != "" && (op != "CopyBlob" || name != "x-ms-copy-source") {
			return "UnsupportedHeader", "DevCloud does not support the header " + name + " for this operation."
		}
	}
	if blobType := req.Header.Get("x-ms-blob-type"); op == "PutBlob" && blobType != "" && blobType != "BlockBlob" && blobType != "AppendBlob" {
		return "UnsupportedHeader", "DevCloud supports only block blobs and append blobs."
	}
	return "", ""
}

// stripAccount removes the account name that starts a path-style URI.
func stripAccount(uri, account string) string {
	for _, accPrefix := range []string{"/" + account, "/devstoreaccount1"} {
		if strings.HasPrefix(uri, accPrefix+"/") {
			return uri[len(accPrefix):]
		} else if strings.HasPrefix(uri, accPrefix+"?") {
			return "/" + uri[len(accPrefix):]
		} else if uri == accPrefix {
			return "/"
		}
	}
	return uri
}

func (p *Provider) HandleRequest(ctx context.Context, _ string, req *http.Request) (*plugin.Response, error) {
	account := "devstoreaccount1"
	if id, ok := auth.FromContext(ctx); ok && id.AccessKeyID != "" {
		account = id.AccessKeyID
	}

	uri := stripAccount(req.URL.RequestURI(), account)

	op, params := generated.MatchOperation(req.Method, uri)
	if op == "" {
		// Not ErrUnhandledOp: the gateway's generic engine would match the account
		// name as a container and answer with a made-up success.
		return p.errorReply(req, http.StatusBadRequest, "InvalidUri", "DevCloud does not support this Blob Storage operation."), nil
	}
	op = refine(op, req)

	if container, ok := params["container"]; ok && container != "" {
		if container == "." || strings.Contains(container, "..") || strings.Contains(container, "/") || strings.Contains(container, "\\") {
			return p.errorReply(req, http.StatusBadRequest, "InvalidResourceName", "The specified resource name contains invalid characters."), nil
		}
	}
	if _, ok := params["blob"]; ok {
		// The router drops empty segments and does not decode, but both are part
		// of a blob name.
		path, _, _ := strings.Cut(uri, "?")
		_, name, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
		name, err := url.PathUnescape(name)
		if err != nil {
			return p.errorReply(req, http.StatusBadRequest, "InvalidUri", "The requested URI does not represent any resource on the server."), nil
		}
		params["blob"] = name
	}
	if code, message := unsupported(op, req); code != "" {
		return p.errorReply(req, http.StatusBadRequest, code, message), nil
	}
	if req.Header.Get("x-ms-lease-id") != "" && params["blob"] != "" {
		return p.errorReply(req, http.StatusPreconditionFailed, "LeaseNotPresentWithBlobOperation", "There is currently no lease on the blob."), nil
	}
	conds, err := conditions(req.Header, "")
	if err != nil {
		return p.errorReply(req, http.StatusBadRequest, "InvalidHeaderValue", "The value for one of the HTTP headers is not in the correct format."), nil
	}

	switch op {
	case "CreateContainer":
		container := params["container"]
		info, err := p.store.CreateContainer(account, container)
		if errors.Is(err, ErrContainerAlreadyExists) {
			return p.errorReply(req, http.StatusConflict, "ContainerAlreadyExists", "The specified container already exists."), nil
		}
		if errors.Is(err, ErrInvalidName) {
			return p.errorReply(req, http.StatusBadRequest, "InvalidResourceName", "The specified resource name contains invalid characters."), nil
		}
		if err != nil {
			return p.errorReply(req, http.StatusInternalServerError, "InternalError", err.Error()), nil
		}
		headers := map[string]string{
			"ETag":          info.ETag,
			"Last-Modified": info.CreatedAt.Format(http.TimeFormat),
		}
		return p.reply(req, http.StatusCreated, headers, nil), nil

	case "DeleteContainer":
		container := params["container"]
		err := p.store.DeleteContainer(account, container, conds)
		if err != nil {
			return p.storeError(req, err), nil
		}
		return p.reply(req, http.StatusAccepted, nil, nil), nil

	case "GetContainerProperties":
		container := params["container"]
		info, err := p.store.GetContainer(account, container)
		if errors.Is(err, ErrContainerNotFound) {
			return p.errorReply(req, http.StatusNotFound, "ContainerNotFound", "The specified container does not exist."), nil
		}
		if errors.Is(err, ErrInvalidName) {
			return p.errorReply(req, http.StatusBadRequest, "InvalidResourceName", "The specified resource name contains invalid characters."), nil
		}
		if err != nil {
			return p.errorReply(req, http.StatusInternalServerError, "InternalError", err.Error()), nil
		}
		headers := map[string]string{
			"ETag":                                info.ETag,
			"Last-Modified":                       info.CreatedAt.Format(http.TimeFormat),
			"x-ms-lease-status":                   "unlocked",
			"x-ms-lease-state":                    "available",
			"x-ms-has-immutability-policy":        "false",
			"x-ms-has-legal-hold":                 "false",
			"x-ms-default-encryption-scope":       "$account-encryption-key",
			"x-ms-deny-encryption-scope-override": "false",
		}
		writeMetadataHeaders(headers, info.Metadata)
		return p.reply(req, http.StatusOK, headers, nil), nil

	case "ListContainers":
		containers, err := p.store.ListContainers(account)
		if err != nil {
			return p.storeError(req, err), nil
		}
		names := make([]string, len(containers))
		for i, c := range containers {
			names[i] = c.Name
		}
		page, err := paginate(names, req.URL.Query())
		if err != nil {
			return p.errorReply(req, http.StatusBadRequest, "InvalidQueryParameterValue", err.Error()), nil
		}
		res := XMLContainerEnumerationResults{
			ServiceEndpoint: fmt.Sprintf("http://%s/%s/", req.Host, account),
			XMLListPage:     page.XMLListPage,
			Containers: XMLContainersWrapper{
				Container: make([]XMLContainerItem, 0, len(containers)),
			},
		}
		for _, i := range page.items {
			c := containers[i]
			res.Containers.Container = append(res.Containers.Container, XMLContainerItem{
				Name: c.Name,
				Properties: XMLContainerProperties{
					LastModified:                c.CreatedAt.Format(http.TimeFormat),
					Etag:                        c.ETag,
					LeaseStatus:                 "unlocked",
					LeaseState:                  "available",
					DefaultEncryptionScope:      "$account-encryption-key",
					DenyEncryptionScopeOverride: "false",
					HasImmutabilityPolicy:       "false",
					HasLegalHold:                "false",
				},
			})
		}
		xmlBytes, err := xml.MarshalIndent(res, "", "  ")
		if err != nil {
			return p.errorReply(req, http.StatusInternalServerError, "InternalError", err.Error()), nil
		}
		body := append([]byte(xml.Header), xmlBytes...)
		headers := map[string]string{
			"Content-Type": "application/xml",
		}
		return p.reply(req, http.StatusOK, headers, body), nil

	case "PutBlob":
		container := params["container"]
		blob := params["blob"]
		opts := PutBlobOptions{
			Properties: requestProperties(req.Header),
			Conditions: conds,
			BlobType:   req.Header.Get("x-ms-blob-type"),
			Metadata:   extractMetadata(req.Header),
		}
		if opts.BlobType != "AppendBlob" {
			opts.MD5 = "" // computed from the body
		} else if req.ContentLength != 0 {
			return p.errorReply(req, http.StatusBadRequest, "InvalidHeaderValue", "An append blob is created without a body."), nil
		}
		opts.ContentType = cmp.Or(opts.ContentType, req.Header.Get("Content-Type"))
		opts.CacheControl = cmp.Or(opts.CacheControl, req.Header.Get("Cache-Control"))
		opts.ContentEncoding = cmp.Or(opts.ContentEncoding, req.Header.Get("Content-Encoding"))
		opts.ContentLanguage = cmp.Or(opts.ContentLanguage, req.Header.Get("Content-Language"))
		info, err := p.store.PutBlobWithOptions(account, container, blob, opts, req.Body)
		if err != nil {
			return p.storeError(req, err), nil
		}
		headers := map[string]string{
			"ETag":                          info.ETag,
			"Last-Modified":                 info.LastModified.Format(http.TimeFormat),
			"Content-MD5":                   base64MD5(info.MD5),
			"x-ms-request-server-encrypted": "true",
		}
		return p.reply(req, http.StatusCreated, headers, nil), nil

	case "PutBlock":
		container := params["container"]
		blob := params["blob"]
		blockID := req.URL.Query().Get("blockid")
		if blockID == "" {
			return p.errorReply(req, http.StatusBadRequest, "InvalidQueryParameterValue", "Value for one of the query parameters specified in the request is invalid."), nil
		}
		err := p.store.StageBlock(account, container, blob, blockID, req.Body)
		if err != nil {
			return p.storeError(req, err), nil
		}
		headers := map[string]string{
			"x-ms-request-server-encrypted": "true",
		}
		return p.reply(req, http.StatusCreated, headers, nil), nil

	case "PutBlockList":
		container := params["container"]
		blob := params["blob"]
		bodyBytes, err := io.ReadAll(req.Body)
		if err != nil {
			return p.errorReply(req, http.StatusBadRequest, "InvalidXmlDocument", "XML specified is not syntactically valid."), nil
		}
		var blockListReq XMLBlockListRequest
		if len(bodyBytes) > 0 {
			if err := xml.Unmarshal(bodyBytes, &blockListReq); err != nil {
				return p.errorReply(req, http.StatusBadRequest, "InvalidXmlDocument", "XML specified is not syntactically valid."), nil
			}
		}
		var blockIDs []string
		for _, item := range blockListReq.Blocks {
			id := strings.TrimSpace(item.ID)
			if id != "" {
				blockIDs = append(blockIDs, id)
			}
		}
		opts := PutBlobOptions{
			Properties: requestProperties(req.Header),
			Conditions: conds,
			Metadata:   extractMetadata(req.Header),
		}
		info, err := p.store.CommitBlockList(account, container, blob, blockIDs, opts)
		if err != nil {
			return p.storeError(req, err), nil
		}
		headers := map[string]string{
			"ETag":                          info.ETag,
			"Last-Modified":                 info.LastModified.Format(http.TimeFormat),
			"Content-MD5":                   base64MD5(info.MD5),
			"x-ms-request-server-encrypted": "true",
		}
		return p.reply(req, http.StatusCreated, headers, nil), nil

	case "SetBlobMetadata":
		container := params["container"]
		blob := params["blob"]
		metadata := extractMetadata(req.Header)
		info, err := p.store.SetBlobMetadata(account, container, blob, metadata, conds)
		if err != nil {
			return p.storeError(req, err), nil
		}
		headers := map[string]string{
			"ETag":          info.ETag,
			"Last-Modified": info.LastModified.Format(http.TimeFormat),
		}
		return p.reply(req, http.StatusOK, headers, nil), nil

	case "SetBlobProperties":
		for _, name := range []string{"x-ms-blob-content-length", "x-ms-sequence-number-action", "x-ms-blob-sequence-number"} {
			if req.Header.Get(name) != "" {
				return p.errorReply(req, http.StatusBadRequest, "UnsupportedHeader", "The header "+name+" is only for page blobs."), nil
			}
		}
		info, err := p.store.SetBlobProperties(account, params["container"], params["blob"], requestProperties(req.Header), conds)
		if err != nil {
			return p.storeError(req, err), nil
		}
		return p.reply(req, http.StatusOK, map[string]string{
			"ETag":          info.ETag,
			"Last-Modified": info.LastModified.Format(http.TimeFormat),
		}, nil), nil

	case "CopyBlob":
		source, code, message := copySource(req, account)
		if code != "" {
			return p.errorReply(req, http.StatusBadRequest, code, message), nil
		}
		info, err := p.store.CopyBlob(account, params["container"], params["blob"], source,
			PutBlobOptions{Conditions: conds, Metadata: extractMetadata(req.Header)})
		if err != nil {
			return p.storeError(req, err), nil
		}
		return p.reply(req, http.StatusAccepted, map[string]string{
			"ETag":             info.ETag,
			"Last-Modified":    info.LastModified.Format(http.TimeFormat),
			"x-ms-copy-id":     info.Copy.ID,
			"x-ms-copy-status": "success",
		}, nil), nil

	case "AppendBlock":
		limits := [2]int64{-1, -1}
		for i, name := range []string{"x-ms-blob-condition-appendpos", "x-ms-blob-condition-maxsize"} {
			if v := req.Header.Get(name); v != "" {
				n, err := strconv.ParseInt(v, 10, 64)
				if err != nil || n < 0 {
					return p.errorReply(req, http.StatusBadRequest, "InvalidHeaderValue", "The value of "+name+" is not in the correct format."), nil
				}
				limits[i] = n
			}
		}
		data, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		headers := map[string]string{"x-ms-request-server-encrypted": "true"}
		if want := req.Header.Get("Content-MD5"); want != "" {
			sum := md5.Sum(data)
			if base64.StdEncoding.EncodeToString(sum[:]) != want {
				return p.errorReply(req, http.StatusBadRequest, "Md5Mismatch", "The MD5 value specified in the request did not match the MD5 value calculated by the server."), nil
			}
			headers["Content-MD5"] = want
		}
		info, offset, err := p.store.AppendBlock(account, params["container"], params["blob"], data, conds, limits[0], limits[1])
		if err != nil {
			return p.storeError(req, err), nil
		}
		headers["ETag"] = info.ETag
		headers["Last-Modified"] = info.LastModified.Format(http.TimeFormat)
		headers["x-ms-blob-append-offset"] = strconv.FormatInt(offset, 10)
		headers["x-ms-blob-committed-block-count"] = strconv.Itoa(info.Blocks)
		return p.reply(req, http.StatusCreated, headers, nil), nil

	case "GetBlobMetadata":
		info, err := p.store.GetBlobProperties(account, params["container"], params["blob"], conds)
		if err != nil {
			return p.storeError(req, err), nil
		}
		headers := map[string]string{
			"ETag":          info.ETag,
			"Last-Modified": info.LastModified.Format(http.TimeFormat),
		}
		writeMetadataHeaders(headers, info.Metadata)
		return p.reply(req, http.StatusOK, headers, nil), nil

	case "GetBlob":
		container := params["container"]
		blob := params["blob"]
		info, data, err := p.store.GetBlob(account, container, blob, conds)
		if err != nil {
			return p.storeError(req, err), nil
		}
		headers := blobHeaders(info)
		headers["Accept-Ranges"] = "bytes"

		rangeHeader := req.Header.Get("x-ms-range")
		if rangeHeader == "" {
			rangeHeader = req.Header.Get("Range")
		}

		if rangeHeader != "" && info.Size > 0 {
			start := int64(0)
			end := info.Size - 1
			trimmed := strings.TrimPrefix(rangeHeader, "bytes=")
			parts := strings.Split(trimmed, "-")
			if len(parts) >= 1 && parts[0] != "" {
				_, _ = fmt.Sscanf(parts[0], "%d", &start)
			}
			if len(parts) >= 2 && parts[1] != "" {
				_, _ = fmt.Sscanf(parts[1], "%d", &end)
			}
			if start < 0 {
				start = 0
			}
			if end >= info.Size {
				end = info.Size - 1
			}
			if start > end {
				start = end
			}
			slicedData := data[start : end+1]
			if md5, ok := headers["Content-MD5"]; ok { // of the whole blob, not of the range
				headers["x-ms-blob-content-md5"] = md5
				delete(headers, "Content-MD5")
			}
			headers["Content-Range"] = fmt.Sprintf("bytes %d-%d/%d", start, end, info.Size)
			headers["Content-Length"] = fmt.Sprintf("%d", len(slicedData))
			return p.reply(req, http.StatusPartialContent, headers, slicedData), nil
		}

		if info.Size > 0 {
			headers["Content-Range"] = fmt.Sprintf("bytes 0-%d/%d", info.Size-1, info.Size)
		} else {
			headers["Content-Range"] = "bytes */0"
		}
		return p.reply(req, http.StatusOK, headers, data), nil

	case "GetBlobProperties":
		container := params["container"]
		blob := params["blob"]
		info, err := p.store.GetBlobProperties(account, container, blob, conds)
		if err != nil {
			return p.storeError(req, err), nil
		}
		return p.reply(req, http.StatusOK, blobHeaders(info), nil), nil

	case "DeleteBlob":
		container := params["container"]
		blob := params["blob"]
		// "only" deletes the snapshots, and DevCloud has none.
		err := p.store.DeleteBlob(account, container, blob, conds, req.Header.Get("x-ms-delete-snapshots") == "only")
		if err != nil {
			return p.storeError(req, err), nil
		}
		headers := map[string]string{
			"x-ms-delete-type-permanent": "true",
		}
		return p.reply(req, http.StatusAccepted, headers, nil), nil

	case "ListBlobs":
		container := params["container"]
		blobs, err := p.store.ListBlobs(account, container)
		if err != nil {
			return p.storeError(req, err), nil
		}
		names := make([]string, len(blobs))
		for i, b := range blobs {
			names[i] = b.Name
		}
		page, err := paginate(names, req.URL.Query())
		if err != nil {
			return p.errorReply(req, http.StatusBadRequest, "InvalidQueryParameterValue", err.Error()), nil
		}
		res := XMLBlobEnumerationResults{
			ServiceEndpoint: fmt.Sprintf("http://%s/%s/", req.Host, account),
			ContainerName:   container,
			XMLListPage:     page.XMLListPage,
			Blobs:           XMLBlobsWrapper{BlobPrefix: page.prefixes},
		}
		for _, i := range page.items {
			b := blobs[i]
			tier, inferred := "Hot", "true"
			if b.isAppend() {
				tier, inferred = "", ""
			}
			res.Blobs.Blob = append(res.Blobs.Blob, XMLBlobItem{
				Name: b.Name,
				Properties: XMLBlobProperties{
					CreationTime:       b.CreatedAt.Format(http.TimeFormat),
					LastModified:       b.LastModified.Format(http.TimeFormat),
					Etag:               b.ETag,
					ContentLength:      b.Size,
					ContentType:        b.ContentType,
					ContentEncoding:    b.ContentEncoding,
					ContentLanguage:    b.ContentLanguage,
					ContentMD5:         base64MD5(b.MD5),
					CacheControl:       b.CacheControl,
					ContentDisposition: b.ContentDisposition,
					BlobType:           b.blobType(),
					AccessTier:         tier,
					AccessTierInferred: inferred,
					LeaseStatus:        "unlocked",
					LeaseState:         "available",
					ServerEncrypted:    "true",
				},
			})
		}
		xmlBytes, err := xml.MarshalIndent(res, "", "  ")
		if err != nil {
			return p.errorReply(req, http.StatusInternalServerError, "InternalError", err.Error()), nil
		}
		body := append([]byte(xml.Header), xmlBytes...)
		headers := map[string]string{
			"Content-Type": "application/xml",
		}
		return p.reply(req, http.StatusOK, headers, body), nil
	}

	return nil, plugin.ErrUnhandledOp
}

// copySource reads the headers that name the source of Copy Blob. It must be a
// blob of the same account in this DevCloud.
func copySource(req *http.Request, account string) (source CopySource, code, message string) {
	var err error
	if source.Conditions, err = conditions(req.Header, "x-ms-source-"); err != nil {
		return source, "InvalidHeaderValue", "The value for one of the HTTP headers is not in the correct format."
	}
	u, err := url.Parse(req.Header.Get("x-ms-copy-source"))
	if err != nil {
		return source, "InvalidHeaderValue", "The value of x-ms-copy-source is not a URL."
	}
	if u.Host != "" && !strings.EqualFold(u.Host, req.Host) {
		return source, "CopyAcrossAccountsNotSupported", "DevCloud copies only from a blob that it stores itself."
	}
	if query := u.Query(); query.Has("snapshot") || query.Has("versionid") {
		return source, "UnsupportedHeader", "DevCloud does not keep snapshots or versions of a blob."
	}
	path := strings.TrimPrefix(stripAccount(u.EscapedPath(), account), "/")
	container, blob, _ := strings.Cut(path, "/")
	if source.Blob, err = url.PathUnescape(blob); err != nil || blob == "" {
		return source, "InvalidHeaderValue", "The value of x-ms-copy-source does not name a blob."
	}
	source.Container = container
	u.RawQuery = "" // it can hold a signature
	source.URL = u.String()
	return source, "", ""
}

func (p *Provider) ListResources(ctx context.Context) ([]plugin.Resource, error) {
	account := "devstoreaccount1"
	containers, err := p.store.ListContainers(account)
	if err != nil {
		return []plugin.Resource{}, nil
	}
	res := make([]plugin.Resource, 0, len(containers))
	for _, c := range containers {
		res = append(res, plugin.Resource{
			Type: "container",
			ID:   c.Name,
			Name: c.Name,
		})
	}
	return res, nil
}

type XMLContainerEnumerationResults struct {
	XMLName         xml.Name `xml:"EnumerationResults"`
	ServiceEndpoint string   `xml:"ServiceEndpoint,attr"`
	XMLListPage
	Containers XMLContainersWrapper `xml:"Containers"`
}

type XMLContainersWrapper struct {
	Container []XMLContainerItem `xml:"Container"`
}

type XMLContainerItem struct {
	Name       string                 `xml:"Name"`
	Properties XMLContainerProperties `xml:"Properties"`
}

type XMLContainerProperties struct {
	LastModified                string `xml:"Last-Modified"`
	Etag                        string `xml:"Etag"`
	LeaseStatus                 string `xml:"LeaseStatus"`
	LeaseState                  string `xml:"LeaseState"`
	DefaultEncryptionScope      string `xml:"DefaultEncryptionScope"`
	DenyEncryptionScopeOverride string `xml:"DenyEncryptionScopeOverride"`
	HasImmutabilityPolicy       string `xml:"HasImmutabilityPolicy"`
	HasLegalHold                string `xml:"HasLegalHold"`
}

type XMLBlobEnumerationResults struct {
	XMLName         xml.Name `xml:"EnumerationResults"`
	ServiceEndpoint string   `xml:"ServiceEndpoint,attr"`
	ContainerName   string   `xml:"ContainerName,attr"`
	XMLListPage
	Blobs XMLBlobsWrapper `xml:"Blobs"`
}

type XMLBlobsWrapper struct {
	Blob       []XMLBlobItem   `xml:"Blob"`
	BlobPrefix []XMLBlobPrefix `xml:"BlobPrefix"`
}

type XMLBlobPrefix struct {
	Name string `xml:"Name"`
}

// XMLListPage repeats the parameters of a list request and has the marker of
// the next page.
type XMLListPage struct {
	Prefix     string `xml:"Prefix,omitempty"`
	Marker     string `xml:"Marker,omitempty"`
	MaxResults int    `xml:"MaxResults,omitempty"`
	Delimiter  string `xml:"Delimiter,omitempty"`
	NextMarker string `xml:"NextMarker"`
}

type listPage struct {
	XMLListPage
	items    []int // indexes of the listed names
	prefixes []XMLBlobPrefix
}

// paginate selects the page of sorted names that a list request asks for. The
// marker is the first name or common prefix of the next page.
func paginate(names []string, query url.Values) (listPage, error) {
	page := listPage{XMLListPage: XMLListPage{
		Prefix: query.Get("prefix"), Marker: query.Get("marker"), Delimiter: query.Get("delimiter"),
	}}
	limit := 5000
	if v := query.Get("maxresults"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return page, errors.New("the value of maxresults must be a positive integer")
		}
		page.MaxResults = n
		limit = min(n, limit)
	}
	first, err := base64.URLEncoding.DecodeString(page.Marker)
	if err != nil {
		return page, errors.New("the value of marker is not one that DevCloud returned")
	}
	last := ""
	for i, name := range names {
		rest, ok := strings.CutPrefix(name, page.Prefix)
		if !ok {
			continue
		}
		common := false
		if page.Delimiter != "" {
			if before, _, found := strings.Cut(rest, page.Delimiter); found {
				name, common = page.Prefix+before+page.Delimiter, true
			}
		}
		if name < string(first) || common && name == last {
			continue
		}
		if len(page.items)+len(page.prefixes) == limit {
			page.NextMarker = base64.URLEncoding.EncodeToString([]byte(name))
			break
		}
		if common {
			page.prefixes = append(page.prefixes, XMLBlobPrefix{Name: name})
			last = name
		} else {
			page.items = append(page.items, i)
		}
	}
	return page, nil
}

type XMLBlobItem struct {
	Name       string            `xml:"Name"`
	Properties XMLBlobProperties `xml:"Properties"`
}

type XMLBlobProperties struct {
	CreationTime       string `xml:"Creation-Time"`
	LastModified       string `xml:"Last-Modified"`
	Etag               string `xml:"Etag"`
	ContentLength      int64  `xml:"Content-Length"`
	ContentType        string `xml:"Content-Type"`
	ContentEncoding    string `xml:"Content-Encoding"`
	ContentLanguage    string `xml:"Content-Language"`
	ContentCRC64       string `xml:"Content-CRC64"`
	ContentMD5         string `xml:"Content-MD5"`
	CacheControl       string `xml:"Cache-Control"`
	ContentDisposition string `xml:"Content-Disposition"`
	BlobType           string `xml:"BlobType"`
	AccessTier         string `xml:"AccessTier,omitempty"`
	AccessTierInferred string `xml:"AccessTierInferred,omitempty"`
	LeaseStatus        string `xml:"LeaseStatus"`
	LeaseState         string `xml:"LeaseState"`
	ServerEncrypted    string `xml:"ServerEncrypted"`
}

type XMLBlockItem struct {
	XMLName xml.Name
	ID      string `xml:",chardata"`
}

type XMLBlockListRequest struct {
	XMLName xml.Name       `xml:"BlockList"`
	Blocks  []XMLBlockItem `xml:",any"`
}

func init() {
	plugin.DefaultRegistry.Register("blob", func() plugin.ServicePlugin {
		return &Provider{}
	})
}
