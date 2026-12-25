// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// readCondition returns the status that the conditional headers of a GetObject
// or HeadObject call for: 200, 304 or 412. An ETag header overrides the date
// header it is paired with, and a date that does not parse is ignored.
func readCondition(headers http.Header, meta *ObjectMeta) int {
	if tags := headers.Get("If-Match"); tags != "" {
		if !matchesETag(tags, meta.ETag) {
			return http.StatusPreconditionFailed
		}
	} else if date, err := http.ParseTime(headers.Get("If-Unmodified-Since")); err == nil && meta.LastModified.After(date) {
		return http.StatusPreconditionFailed
	}
	if tags := headers.Get("If-None-Match"); tags != "" {
		if matchesETag(strings.ReplaceAll(tags, "W/", ""), meta.ETag) {
			return http.StatusNotModified
		}
	} else if date, err := http.ParseTime(headers.Get("If-Modified-Since")); err == nil && !meta.LastModified.After(date) {
		return http.StatusNotModified
	}
	return http.StatusOK
}

// matchesETag reports whether a comma-separated header names the ETag, with or
// without quotes, or is "*".
func matchesETag(header, etag string) bool {
	return slices.ContainsFunc(strings.Split(header, ","), func(tag string) bool {
		tag = strings.TrimSpace(tag)
		return tag == "*" || quoteETag(tag) == etag
	})
}

// checkWriteConditions applies If-None-Match and If-Match to a write over
// previous, which is nil when the key is free. Caller holds objectMu from
// before previous was read until the write is committed.
func checkWriteConditions(headers http.Header, previous *ObjectMeta) error {
	failed := s3Error("PreconditionFailed", http.StatusPreconditionFailed, "At least one of the preconditions you specified did not hold.")
	if value := headers.Get("If-None-Match"); value != "" {
		if value != "*" {
			// Not NotImplemented: the gateway hands that to the CRUD engine.
			return s3Error("InvalidArgument", http.StatusBadRequest, "If-None-Match on a write must be *")
		}
		if previous != nil {
			return failed
		}
	}
	if value := headers.Get("If-Match"); value != "" {
		if previous == nil {
			return s3Error("NoSuchKey", http.StatusNotFound, "The specified key does not exist.")
		}
		if quoteETag(value) != previous.ETag {
			return failed
		}
	}
	return nil
}

// byteRange returns the part of an object that a Range header names. S3 does not
// support several ranges, so that header, like one that is not valid, names the
// whole object: RFC 9110 lets a server ignore it.
func byteRange(header string, size int64) (start, length int64, partial bool, err error) {
	spec, ok := strings.CutPrefix(header, "bytes=")
	first, last, dash := strings.Cut(spec, "-")
	if !ok || !dash || first+last == "" || strings.Trim(first+last, "0123456789") != "" {
		return 0, size, false, nil
	}
	// ParseInt returns the largest int64 for a number that is out of range.
	start, _ = strconv.ParseInt(first, 10, 64)
	end, _ := strconv.ParseInt(last, 10, 64)
	switch {
	case first == "":
		start, end = max(size-end, 0), size-1
	case last == "":
		end = size - 1
	case start > end:
		return 0, size, false, nil
	}
	if start >= size {
		return 0, 0, false, s3Error("InvalidRange", http.StatusRequestedRangeNotSatisfiable, "The requested range cannot be satisfied.")
	}
	return start, min(end, size-1) - start + 1, true, nil
}
