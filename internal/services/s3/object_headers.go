// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

const (
	metaPrefix         = "x-amz-meta-"
	redirectHeader     = "x-amz-website-redirect-location"
	defaultContentType = "application/octet-stream"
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

func headersFromRequest(header http.Header) objectHeaders {
	result := objectHeaders{}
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
		}
		if value != "" || strings.HasPrefix(name, metaPrefix) {
			result[name] = value
		}
	}
	return result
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
