// SPDX-License-Identifier: Apache-2.0

package azuretable

import (
	"cmp"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

var errInvalidFilter = errors.New("the $filter expression is not valid or DevCloud cannot evaluate it")

type predicate func(Entity) bool

// guid and binary keep these types apart from text, because a comparison of
// different types matches nothing.
type (
	guid   string
	binary string
)

// filterToken is a literal in quotes with its type, a parenthesis, or a word.
var filterToken = regexp.MustCompile(`^\s*([A-Za-z]*'(?:[^']|'')*'|[()]|[^\s()']+)`)

// parseFilter compiles a $filter: comparisons of a property with a constant,
// joined by and, or, not and parentheses.
func parseFilter(filter string) (predicate, error) {
	if strings.TrimSpace(filter) == "" {
		return func(Entity) bool { return true }, nil
	}
	p := &filterParser{}
	for rest := filter; strings.TrimSpace(rest) != ""; {
		m := filterToken.FindStringSubmatch(rest)
		if m == nil {
			return nil, errInvalidFilter
		}
		p.tokens = append(p.tokens, m[1])
		rest = rest[len(m[0]):]
	}
	match, err := p.or()
	if err != nil || len(p.tokens) > 0 {
		return nil, errInvalidFilter
	}
	return match, nil
}

type filterParser struct{ tokens []string }

func (p *filterParser) next() string {
	if len(p.tokens) == 0 {
		return ""
	}
	token := p.tokens[0]
	p.tokens = p.tokens[1:]
	return token
}

func (p *filterParser) accept(token string) bool {
	if len(p.tokens) == 0 || p.tokens[0] != token {
		return false
	}
	p.next()
	return true
}

func (p *filterParser) or() (predicate, error) {
	left, err := p.and()
	for err == nil && p.accept("or") {
		a := left
		var b predicate
		b, err = p.and()
		left = func(e Entity) bool { return a(e) || b(e) }
	}
	return left, err
}

func (p *filterParser) and() (predicate, error) {
	left, err := p.not()
	for err == nil && p.accept("and") {
		a := left
		var b predicate
		b, err = p.not()
		left = func(e Entity) bool { return a(e) && b(e) }
	}
	return left, err
}

func (p *filterParser) not() (predicate, error) {
	if p.accept("not") {
		match, err := p.not()
		return func(e Entity) bool { return !match(e) }, err
	}
	if p.accept("(") {
		match, err := p.or()
		if err == nil && !p.accept(")") {
			err = errInvalidFilter
		}
		return match, err
	}
	return p.comparison()
}

var propertyName = regexp.MustCompile(`^[\p{L}_][\p{L}\p{N}_]*$`)

var comparisons = map[string][]int{ // the results of cmp.Compare that match
	"eq": {0}, "ne": {-1, 1}, "gt": {1}, "ge": {0, 1}, "lt": {-1}, "le": {-1, 0},
}

func (p *filterParser) comparison() (predicate, error) {
	name := p.next()
	want, known := comparisons[p.next()]
	constant, err := parseConstant(p.next())
	if err != nil || !known || !propertyName.MatchString(name) {
		return nil, errInvalidFilter
	}
	return func(e Entity) bool {
		result, ok := compare(propertyValue(e, name), constant)
		return ok && slices.Contains(want, result)
	}, nil
}

func parseConstant(token string) (any, error) {
	if kind, quoted, ok := strings.Cut(token, "'"); ok {
		text := strings.ReplaceAll(strings.TrimSuffix(quoted, "'"), "''", "'")
		switch kind {
		case "":
			return text, nil
		case "datetime":
			return parseTime(text)
		case "guid":
			return guid(strings.ToLower(text)), nil
		case "X", "binary":
			raw, err := hex.DecodeString(text)
			return binary(raw), err
		}
		return nil, errInvalidFilter
	}
	if token == "true" || token == "false" {
		return token == "true", nil
	}
	if token == "" || !strings.ContainsAny(token[:1], "-.0123456789") {
		return nil, errInvalidFilter
	}
	if n, err := strconv.ParseInt(strings.TrimSuffix(token, "L"), 10, 64); err == nil {
		return n, nil
	}
	return strconv.ParseFloat(token, 64)
}

func parseTime(text string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339, text)
	if err != nil {
		t, err = time.Parse("2006-01-02T15:04:05", text)
	}
	return t, err
}

// propertyValue returns a property in the form that parseConstant gives a
// constant of the same type, or nil.
func propertyValue(e Entity, name string) any {
	text, isText := e[name].(string)
	if !isText {
		return e[name]
	}
	kind, _ := e[name+"@odata.type"].(string)
	if name == "Timestamp" {
		kind = "Edm.DateTime"
	}
	var value any = text
	var err error
	switch kind {
	case "Edm.Int64":
		value, err = strconv.ParseInt(text, 10, 64)
	case "Edm.Double":
		value, err = strconv.ParseFloat(text, 64)
	case "Edm.DateTime":
		value, err = parseTime(text)
	case "Edm.Guid":
		value = guid(strings.ToLower(text))
	case "Edm.Binary":
		var raw []byte
		raw, err = base64.StdEncoding.DecodeString(text)
		value = binary(raw)
	}
	if err != nil {
		return nil
	}
	return value
}

// compare reports false for a missing property and for values of different types.
func compare(value, constant any) (int, bool) {
	switch v := value.(type) {
	case string:
		c, ok := constant.(string)
		return cmp.Compare(v, c), ok
	case guid:
		c, ok := constant.(guid)
		return cmp.Compare(v, c), ok
	case binary:
		c, ok := constant.(binary)
		return cmp.Compare(v, c), ok
	case time.Time:
		c, ok := constant.(time.Time)
		return v.Compare(c), ok
	case bool:
		c, ok := constant.(bool)
		return cmp.Compare(fmt.Sprint(v), fmt.Sprint(c)), ok
	case int64:
		if c, ok := constant.(int64); ok {
			return cmp.Compare(v, c), true
		}
		return compare(float64(v), constant)
	case float64: // also every number that JSON decoded
		switch c := constant.(type) {
		case int64:
			return cmp.Compare(v, float64(c)), true
		case float64:
			return cmp.Compare(v, c), true
		}
	}
	return 0, false
}
