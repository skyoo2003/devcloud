// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"bytes"
	"crypto/md5"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

const (
	metaPrefix         = "x-amz-meta-"
	redirectHeader     = "x-amz-website-redirect-location"
	taggingHeader      = "x-amz-tagging"
	defaultContentType = "binary/octet-stream"
	maxUserMetadata    = 2048
)

// objectHeaders are the headers of an upload that reads return: the user
// metadata and the standard ones. Names are in lower case, as S3 returns them.
// The content type has its own field in ObjectMeta.
type objectHeaders map[string]string

// Value stores the headers as JSON.
func (h objectHeaders) Value() (driver.Value, error) {
	if len(h) == 0 {
		return "", nil
	}
	data, err := json.Marshal(h)
	return string(data), err
}

// Scan reads what Value stored. Rows from v1.7.0 and earlier are empty.
func (h *objectHeaders) Scan(value any) error {
	*h = nil
	text, ok := value.(string)
	if !ok {
		return fmt.Errorf("s3: object headers have type %T", value)
	}
	if text == "" {
		return nil
	}
	return json.Unmarshal([]byte(text), h)
}

func headersFromRequest(header http.Header) (objectHeaders, error) {
	result := objectHeaders{}
	metadataSize := 0
	for name, values := range header {
		name = strings.ToLower(name)
		value := strings.Join(values, ",")
		switch name {
		case "content-encoding":
			value = withoutAWSChunked(value)
		case "cache-control", "content-disposition", "content-language", "expires", redirectHeader:
		default:
			if !strings.HasPrefix(name, metaPrefix) {
				continue
			}
			metadataSize += len(name) - len(metaPrefix) + len(value)
		}
		if value != "" || strings.HasPrefix(name, metaPrefix) {
			result[name] = value
		}
	}
	if metadataSize > maxUserMetadata {
		return nil, s3Error("MetadataTooLarge", http.StatusBadRequest, "Your metadata headers exceed the maximum allowed metadata size")
	}
	return result, nil
}

// tagsFromHeader reads the tags of an upload, which are in URL query form.
func tagsFromHeader(value string) (map[string]string, error) {
	query, err := url.ParseQuery(value)
	tags := make(map[string]string, len(query))
	for name, values := range query {
		if len(values) != 1 {
			err = errors.New("duplicate tag")
		}
		tags[name] = values[0]
	}
	if err != nil {
		return nil, s3Error("InvalidArgument", http.StatusBadRequest, "The header 'x-amz-tagging' shall be encoded as UTF-8 then URLEncoded URL query parameters without tag name duplicates.")
	}
	if len(tags) > 10 {
		return nil, s3Error("BadRequest", http.StatusBadRequest, "Object tags cannot be greater than 10")
	}
	return tags, nil
}

// checkContentMD5 compares the body with the Content-MD5 header, if there is one.
func checkContentMD5(header http.Header, body []byte) error {
	value := header.Get("Content-Md5")
	if value == "" {
		return nil
	}
	want, err := base64.StdEncoding.DecodeString(value)
	if err != nil || len(want) != md5.Size {
		return s3Error("InvalidDigest", http.StatusBadRequest, "The Content-MD5 you specified was invalid.")
	}
	if got := md5.Sum(body); !bytes.Equal(got[:], want) {
		return s3Error("BadDigest", http.StatusBadRequest, "The Content-MD5 you specified did not match what we received.")
	}
	return nil
}

// overrideHeaders applies the response-* parameters of a read, which presigned
// links use to name a download.
func overrideHeaders(response *plugin.Response, query url.Values) error {
	for name := range query {
		header, ok := strings.CutPrefix(name, "response-")
		if !ok {
			continue
		}
		switch header {
		case "content-type":
			response.ContentType = query.Get(name)
		case "cache-control", "content-disposition", "content-encoding", "content-language", "expires":
			response.Headers[header] = query.Get(name)
		default:
			return s3Error("InvalidArgument", http.StatusBadRequest, name+" is not in the set of overridable response headers. Please refer to the S3 API documentation for a complete list of overridable response headers.")
		}
	}
	return nil
}

// withoutAWSChunked removes the encoding that describes the upload, not the object.
func withoutAWSChunked(value string) string {
	var kept []string
	for _, encoding := range strings.Split(value, ",") {
		if encoding = strings.TrimSpace(encoding); encoding != "" && encoding != "aws-chunked" {
			kept = append(kept, encoding)
		}
	}
	return strings.Join(kept, ",")
}

func contentTypeFromRequest(header http.Header) string {
	if contentType := header.Get("Content-Type"); contentType != "" {
		return contentType
	}
	return defaultContentType
}
