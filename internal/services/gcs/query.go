// SPDX-License-Identifier: Apache-2.0

package gcs

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

var (
	ErrNotModified      = errors.New("notModified: precondition failed")
	errInvalidParameter = errors.New("invalid value")
	errInvalidRange     = errors.New("the requested range cannot be satisfied")
)

// conditions are the preconditions of a request on one object. A nil field was
// not sent.
type conditions struct {
	generation                             *int64 // selects a version, and only the live one exists
	generationMatch, generationNotMatch    *int64
	metagenerationMatch, metagenerationNot *int64
	ifMatch, ifNoneMatch                   string // ETags, on reads only
}

func parseConditions(req *http.Request) (c conditions, err error) {
	query := req.URL.Query()
	for name, field := range map[string]**int64{
		"generation":               &c.generation,
		"ifGenerationMatch":        &c.generationMatch,
		"ifGenerationNotMatch":     &c.generationNotMatch,
		"ifMetagenerationMatch":    &c.metagenerationMatch,
		"ifMetagenerationNotMatch": &c.metagenerationNot,
	} {
		if !query.Has(name) {
			continue
		}
		n, err := strconv.ParseInt(query.Get(name), 10, 64)
		if err != nil {
			return c, fmt.Errorf("%w for %s", errInvalidParameter, name)
		}
		*field = &n
	}
	if req.Method == http.MethodGet {
		c.ifMatch, c.ifNoneMatch = req.Header.Get("If-Match"), req.Header.Get("If-None-Match")
	}
	return c, nil
}

// check compares the conditions with the live object, or with nil if there is none.
func (c conditions) check(info *ObjectInfo) error {
	if info == nil {
		// No object has generation 0, which stands for "no live object".
		info = &ObjectInfo{}
	} else if c.generation != nil && *c.generation != info.Generation {
		return ErrObjectNotFound
	}
	if c.generationMatch != nil && *c.generationMatch != info.Generation ||
		c.metagenerationMatch != nil && *c.metagenerationMatch != info.Metageneration ||
		c.ifMatch != "" && !matchesETag(c.ifMatch, info.ETag) {
		return ErrConditionNotMet
	}
	if c.generationNotMatch != nil && *c.generationNotMatch == info.Generation ||
		c.metagenerationNot != nil && *c.metagenerationNot == info.Metageneration ||
		c.ifNoneMatch != "" && matchesETag(c.ifNoneMatch, info.ETag) {
		return ErrNotModified
	}
	return nil
}

func matchesETag(header, etag string) bool {
	return slices.ContainsFunc(strings.Split(header, ","), func(tag string) bool {
		tag = strings.TrimPrefix(strings.TrimSpace(tag), "W/")
		return tag == "*" || strings.Trim(tag, `"`) == strings.Trim(etag, `"`)
	})
}

// parseRange returns the part of an object that a Range header asks for. It is
// not partial without a header, and with one that HTTP lets a server ignore:
// several ranges, or a malformed one.
func parseRange(header string, size int64) (start, end int64, partial bool, err error) {
	spec, ok := strings.CutPrefix(header, "bytes=")
	first, last, dash := strings.Cut(strings.TrimSpace(spec), "-")
	if !ok || !dash || first == "" && last == "" {
		return 0, size, false, nil
	}
	from, fromErr := strconv.ParseUint(first, 10, 63)
	to, toErr := strconv.ParseUint(last, 10, 63)
	if first != "" && fromErr != nil || last != "" && toErr != nil || first != "" && last != "" && to < from {
		return 0, size, false, nil
	}
	start, end = int64(from), size
	if first == "" {
		start = max(0, size-int64(to))
	} else if last != "" && int64(to) < size {
		end = int64(to) + 1
	}
	if start >= size {
		return 0, 0, false, errInvalidRange
	}
	return start, end, true, nil
}

const maxPageSize = 1000

// entry is a line of a listing: an item, or a prefix that stands for all the
// names that begin with it.
type entry struct {
	name   string
	prefix bool
}

// position orders entries. An item comes before a prefix of the same name.
func (e entry) position() string {
	if e.prefix {
		return e.name + "\x00p"
	}
	return e.name + "\x00i"
}

// listPage returns the entries of the page that the query asks for, and the
// token of the next page. The names are sorted.
func listPage(names []string, query url.Values) (page []entry, next string, err error) {
	for _, name := range []string{"matchGlob", "softDeleted", "filter"} {
		if v := query.Get(name); v != "" && v != "false" {
			return nil, "", fmt.Errorf("%w: DevCloud does not support %s", errInvalidParameter, name)
		}
	}
	size := maxPageSize
	if v := query.Get("maxResults"); v != "" {
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil {
			return nil, "", fmt.Errorf("%w for maxResults", errInvalidParameter)
		}
		if n > 0 {
			size = min(size, int(n))
		}
	}
	after, err := base64.RawURLEncoding.DecodeString(query.Get("pageToken"))
	if err != nil {
		return nil, "", fmt.Errorf("%w for pageToken", errInvalidParameter)
	}

	prefix, delimiter := query.Get("prefix"), query.Get("delimiter")
	last := string(after)
	add := func(e entry) (full bool) {
		if e.position() <= last { // on an earlier page, or a prefix that is listed already
			return false
		}
		if len(page) == size {
			return true
		}
		page, last = append(page, e), e.position()
		return false
	}
	for _, name := range names {
		if !strings.HasPrefix(name, prefix) || name < query.Get("startOffset") ||
			query.Get("endOffset") != "" && name >= query.Get("endOffset") {
			continue
		}
		entries := []entry{{name: name}}
		if head, tail, found := strings.Cut(name[len(prefix):], delimiter); found && delimiter != "" {
			if tail != "" || query.Get("includeTrailingDelimiter") != "true" {
				entries = nil
			}
			entries = append(entries, entry{name: prefix + head + delimiter, prefix: true})
		}
		if slices.ContainsFunc(entries, add) {
			return page, base64.RawURLEncoding.EncodeToString([]byte(last)), nil
		}
	}
	return page, "", nil
}
