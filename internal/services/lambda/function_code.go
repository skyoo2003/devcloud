// SPDX-License-Identifier: Apache-2.0

package lambda

import (
	"context"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

// codeSource is where a request says the code of a function or layer is.
type codeSource struct {
	ZipFile         string `json:"ZipFile"` // base64-encoded
	S3Bucket        string `json:"S3Bucket"`
	S3Key           string `json:"S3Key"`
	S3ObjectVersion string `json:"S3ObjectVersion"`
	ImageUri        string `json:"ImageUri"`
}

// readCode returns the archive that c names, which is never empty, or the
// response that refuses the request.
func (p *LambdaProvider) readCode(ctx context.Context, c codeSource) ([]byte, *plugin.Response) {
	refuse := func(message string) ([]byte, *plugin.Response) {
		return nil, lambdaError("InvalidParameterValueException", message, http.StatusBadRequest)
	}
	inS3 := c.S3Bucket != "" || c.S3Key != "" || c.S3ObjectVersion != ""
	var code []byte
	switch {
	case c.ZipFile != "" && inS3:
		return refuse("Please do not provide other FunctionCode parameters when providing a ZipFile.")
	case c.ZipFile != "":
		var err error
		if code, err = base64.StdEncoding.DecodeString(c.ZipFile); err != nil {
			return refuse("ZipFile must be base64-encoded")
		}
	case !inS3:
		return refuse("Please provide a source for function code.")
	case c.S3Bucket == "" || c.S3Key == "":
		return refuse("S3Bucket and S3Key are both required.")
	case c.S3ObjectVersion != "":
		return refuse("DevCloud S3 keeps no object versions, so S3ObjectVersion is not supported.")
	default:
		var resp *plugin.Response
		if code, resp = p.readS3Object(ctx, c.S3Bucket, c.S3Key); resp != nil {
			return nil, resp
		}
	}
	if len(code) == 0 {
		return refuse("Uploaded file must be a non-empty zip")
	}
	return code, nil
}

func (p *LambdaProvider) readS3Object(ctx context.Context, bucket, key string) ([]byte, *plugin.Response) {
	unavailable := func(err error) ([]byte, *plugin.Response) {
		return nil, lambdaError("ServiceException", fmt.Sprintf("read code from S3: %v", err), http.StatusServiceUnavailable)
	}
	object := url.URL{Scheme: "http", Host: fmt.Sprintf("localhost:%d", p.serverPort), Path: "/" + bucket + "/" + key}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, object.String(), nil)
	if err != nil {
		return unavailable(err)
	}
	// Otherwise the client decompresses an object stored with Content-Encoding: gzip.
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return unavailable(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return unavailable(err)
	}
	if resp.StatusCode >= http.StatusInternalServerError {
		return unavailable(fmt.Errorf("status %d", resp.StatusCode))
	}
	if resp.StatusCode != http.StatusOK {
		var s3Error struct{ Code, Message string }
		_ = xml.Unmarshal(body, &s3Error)
		return nil, lambdaError("InvalidParameterValueException",
			fmt.Sprintf("Error occurred while GetObject. S3 Error Code: %s. S3 Error Message: %s", s3Error.Code, s3Error.Message),
			http.StatusBadRequest)
	}
	return body, nil
}
