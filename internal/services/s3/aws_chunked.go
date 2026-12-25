// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"errors"
	"io"
	"net/http"
	"net/http/httputil"
	"strconv"
	"strings"
)

// readUpload reads the request body and removes the aws-chunked framing. That is
// HTTP chunked encoding inside the body, with each signature as a chunk
// extension, so the standard reader decodes it.
func readUpload(req *http.Request) ([]byte, error) {
	if !strings.HasPrefix(req.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
		return io.ReadAll(req.Body)
	}
	data, err := io.ReadAll(httputil.NewChunkedReader(req.Body))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return nil, err
	}
	want := req.Header.Get("X-Amz-Decoded-Content-Length")
	if err != nil || want != "" && want != strconv.Itoa(len(data)) {
		return nil, s3Error("IncompleteBody", http.StatusBadRequest, "You did not provide the number of bytes specified by the Content-Length HTTP header")
	}
	return data, nil
}
