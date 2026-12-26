// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// objectParams are the query parameters that the operations on an object use.
// It lists what is known, so that a sub-resource nobody added here is refused
// and never taken for the object itself.
var objectParams = map[string][]string{
	http.MethodGet:    {"tagging", "uploadId", "partNumber", "versionId", "max-parts", "part-number-marker"},
	http.MethodHead:   {"tagging", "uploadId", "partNumber", "versionId"},
	http.MethodPut:    {"tagging", "uploadId", "partNumber", "versionId"},
	http.MethodDelete: {"tagging", "uploadId", "versionId"},
	http.MethodPost:   {"restore", "select", "select-type", "uploads", "uploadId", "versionId", "delete"},
}

// isRequestParam reports whether a parameter carries a signature or a header, or
// is for the access log, and so does not say which operation is meant.
func isRequestParam(name string) bool {
	switch name {
	case "AWSAccessKeyId", "Signature", "Expires":
		return true
	}
	return strings.HasPrefix(strings.ToLower(name), "x-")
}

// checkObjectParams refuses a request for a sub-resource or a version that
// DevCloud does not have. The code is not NotImplemented, because the gateway
// hands that to the CRUD engine, which would answer with a success.
func checkObjectParams(method string, q url.Values) error {
	read := method == http.MethodGet || method == http.MethodHead
	var unknown []string
	for name := range q {
		if isRequestParam(name) || slices.Contains(objectParams[method], name) {
			continue
		}
		// S3 ignores other parameters. A sub-resource has no value, so a read can
		// tell them apart; a write takes no risk with the object.
		if read && (q.Get(name) != "" || strings.HasPrefix(name, "response-")) {
			continue
		}
		unknown = append(unknown, name)
	}
	if len(unknown) > 0 {
		return s3Error("InvalidRequest", http.StatusBadRequest,
			"DevCloud does not implement "+method+" for the object sub-resource "+slices.Min(unknown))
	}
	if q.Has("versionId") {
		return checkVersionID(q.Get("versionId"))
	}
	return nil
}

const invalidVersion = "Invalid version id specified"

// checkVersionID accepts the only version that DevCloud keeps of an object.
func checkVersionID(id string) error {
	if id != "null" {
		return s3Error("InvalidArgument", http.StatusBadRequest, invalidVersion)
	}
	return nil
}
