// SPDX-License-Identifier: Apache-2.0

package cloudwatchlogs

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// pattern reports whether a log message matches a compiled filter pattern.
type pattern func(message string) bool

// compilePattern compiles a filter pattern: terms, `{ $.field = value }` for
// JSON messages, or `[name, name = value]` for space-delimited ones. See
// https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/FilterAndPatternSyntax.html
func compilePattern(text string) (pattern, error) {
	text = strings.TrimSpace(text)
	for opening, closing := range map[string]string{"{": "}", "[": "]"} {
		inner, found := strings.CutPrefix(text, opening)
		if !found {
			continue
		}
		inner, found = strings.CutSuffix(inner, closing)
		if !found {
			return nil, fmt.Errorf("If a filter pattern starts with '%s' it must end with '%s'", opening, closing) //nolint:staticcheck // the message AWS gives
		}
		if opening == "[" {
			return compileFields(inner)
		}
		matches, err := compileCondition(inner, jsonSelector)
		if err != nil {
			return nil, err
		}
		return func(message string) bool {
			decoder := json.NewDecoder(strings.NewReader(message))
			decoder.UseNumber()
			var event any
			return decoder.Decode(&event) == nil && !decoder.More() && matches(event)
		}, nil
	}
	return compileTerms(text)
}

var (
	term     = regexp.MustCompile(`^([?-]?)(?:"((?:[^"\\]|\\.)*)"|%([^%]+)%|(\S+))(?:\s+|$)`)
	unescape = regexp.MustCompile(`\\(.)`)
)

func compileTerms(text string) (pattern, error) {
	var required, excluded, optional []pattern
	for text != "" {
		parts := term.FindStringSubmatch(text)
		if parts == nil || strings.HasPrefix(parts[4], `"`) { // a quote that is not closed
			return nil, invalidTerm(strings.TrimLeft(text, "?-"))
		}
		text = text[len(parts[0]):]
		phrase := unescape.ReplaceAllString(parts[2], "$1")
		if parts[4] != "" {
			phrase = parts[4]
			if err := checkWord(phrase, "_"); err != nil {
				return nil, err
			}
		}
		matches := func(message string) bool { return strings.Contains(message, phrase) }
		switch {
		case parts[3] != "":
			expression, err := regexp.Compile(parts[3])
			if err != nil {
				return nil, err
			}
			matches = expression.MatchString
		case strings.TrimSpace(phrase) == "": // documented to match everything
			matches = func(string) bool { return true }
		}
		switch parts[1] {
		case "?":
			optional = append(optional, matches)
		case "-":
			excluded = append(excluded, matches)
		default:
			required = append(required, matches)
		}
	}
	return func(message string) bool {
		matches := func(p pattern) bool { return p(message) }
		if len(required)+len(excluded) == 0 { // otherwise AWS ignores the optional terms
			return len(optional) == 0 || slices.ContainsFunc(optional, matches)
		}
		return !slices.ContainsFunc(excluded, matches) &&
			!slices.ContainsFunc(required, func(p pattern) bool { return !p(message) })
	}, nil
}

// checkWord refuses a word without quotes that has other characters than letters,
// digits and those allowed.
func checkWord(word, allowed string) error {
	for _, r := range word {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune(allowed, r) {
			return invalidTerm(string(r))
		}
	}
	return nil
}

func invalidTerm(characters string) error {
	return fmt.Errorf("Invalid character(s) in term '%s'", characters) //nolint:staticcheck // the message AWS gives
}

// condition reports whether an event, decoded for its selector, matches.
type condition func(event any) bool

// selector reads a field name at the start of text. It returns the function that
// gets the field's values from an event, and the length of the name.
type selector func(text string) (values func(event any) []any, length int)

// conditionParser is a recursive descent parser. && binds tighter than ||.
type conditionParser struct {
	rest   string
	choose selector
}

func compileCondition(text string, choose selector) (condition, error) {
	p := &conditionParser{rest: text, choose: choose}
	c, err := p.any()
	if err == nil && strings.TrimSpace(p.rest) != "" {
		err = p.invalid()
	}
	return c, err
}

func (p *conditionParser) invalid() error {
	return fmt.Errorf("Invalid filter pattern at '%s'", strings.TrimSpace(p.rest)) //nolint:staticcheck // like the other messages
}

// accept skips the token if it comes next.
func (p *conditionParser) accept(token string) bool {
	rest, found := strings.CutPrefix(strings.TrimSpace(p.rest), token)
	if found {
		p.rest = rest
	}
	return found
}

func (p *conditionParser) any() (condition, error) {
	left, err := p.all()
	for err == nil && p.accept("||") {
		a, b := left, condition(nil)
		b, err = p.all()
		left = func(event any) bool { return a(event) || b(event) }
	}
	return left, err
}

func (p *conditionParser) all() (condition, error) {
	left, err := p.one()
	for err == nil && p.accept("&&") {
		a, b := left, condition(nil)
		b, err = p.one()
		left = func(event any) bool { return a(event) && b(event) }
	}
	return left, err
}

var (
	is        = regexp.MustCompile(`^\s*IS\s+(NULL|TRUE|FALSE)\b`)
	notExists = regexp.MustCompile(`^\s*NOT\s+EXISTS\b`)
	operators = []string{"!=", ">=", "<=", "=", ">", "<"}
)

func (p *conditionParser) one() (condition, error) {
	if p.accept("(") {
		inner, err := p.any()
		if err == nil && !p.accept(")") {
			err = p.invalid()
		}
		return inner, err
	}
	p.rest = strings.TrimSpace(p.rest)
	values, length := p.choose(p.rest)
	if length == 0 {
		return nil, p.invalid()
	}
	p.rest = p.rest[length:]

	if found := notExists.FindString(p.rest); found != "" {
		p.rest = p.rest[len(found):]
		return func(event any) bool { return len(values(event)) == 0 }, nil
	}
	if found := is.FindStringSubmatch(p.rest); found != nil {
		p.rest = p.rest[len(found[0]):]
		want := map[string]any{"NULL": nil, "TRUE": true, "FALSE": false}[found[1]]
		return func(event any) bool {
			return slices.ContainsFunc(values(event), func(v any) bool {
				switch v.(type) {
				case nil, bool:
					return v == want
				}
				return false
			})
		}, nil
	}
	for _, operator := range operators {
		if p.accept(operator) {
			matches, err := p.value(operator)
			return func(event any) bool { return slices.ContainsFunc(values(event), matches) }, err
		}
	}
	return nil, p.invalid()
}

var literal = regexp.MustCompile(`^(?:"((?:[^"\\]|\\.)*)"|%([^%]+)%|([^\s()&|"%]+))`)

// value reads the right side of a comparison. It returns the test of a field's value.
func (p *conditionParser) value(operator string) (func(any) bool, error) {
	p.rest = strings.TrimSpace(p.rest)
	parts := literal.FindStringSubmatch(p.rest)
	if parts == nil {
		return nil, p.invalid()
	}
	p.rest = p.rest[len(parts[0]):]
	quoted, expression, word := parts[1], parts[2], parts[3]

	if err := checkWord(word, "_*.+-"); err != nil {
		return nil, err
	}
	if number, isNumber := parseNumber(word); isNumber {
		return func(v any) bool {
			text, ok := fieldText(v)
			if !ok {
				return false
			}
			have, isNumber := parseNumber(text)
			if !isNumber {
				return operator == "!="
			}
			order := cmp.Compare(have, number)
			switch operator {
			case "=":
				return order == 0
			case "!=":
				return order != 0
			case ">":
				return order > 0
			case ">=":
				return order >= 0
			case "<":
				return order < 0
			default:
				return order <= 0
			}
		}, nil
	}
	if operator != "=" && operator != "!=" {
		return nil, errors.New("The operator " + operator + " needs a number") //nolint:staticcheck // like the other messages
	}
	if expression == "" { // text, where * stands for any characters
		text := regexp.QuoteMeta(unescape.ReplaceAllString(quoted, "$1") + word)
		expression = "(?s)^" + strings.ReplaceAll(text, `\*`, ".*") + "$"
	}
	compiled, err := regexp.Compile(expression)
	if err != nil {
		return nil, err
	}
	return func(v any) bool {
		text, ok := fieldText(v)
		return ok && compiled.MatchString(text) == (operator == "=")
	}, nil
}

func parseNumber(text string) (float64, bool) {
	number, err := strconv.ParseFloat(text, 64)
	return number, err == nil && strings.ContainsAny(text, "0123456789") // not "Inf"
}

// fieldText returns a string or number as text. AWS compares no other values.
func fieldText(v any) (string, bool) {
	switch v := v.(type) {
	case string:
		return v, true
	case json.Number:
		return v.String(), true
	}
	return "", false
}

var (
	jsonPath    = regexp.MustCompile(`^\$(?:\.?\['[^']+'\]|\.?\[(?:\d+|\*)\]|\.\*|\.[\w-]+)+`)
	jsonSegment = regexp.MustCompile(`\['([^']+)'\]|\[(\d+)\]|(\*)|([\w-]+)`)
)

// jsonSelector reads a property selector such as $.user.roles[0].
func jsonSelector(text string) (func(any) []any, int) {
	path := jsonPath.FindString(text)
	if path == "" {
		return nil, 0
	}
	segments := jsonSegment.FindAllStringSubmatch(path, -1)
	return func(event any) []any {
		values := []any{event}
		for _, segment := range segments {
			var next []any
			for _, value := range values {
				switch value := value.(type) {
				case map[string]any:
					if segment[3] == "*" {
						for _, v := range value {
							next = append(next, v)
						}
					} else if v, ok := value[segment[1]+segment[4]]; ok && segment[2] == "" {
						next = append(next, v)
					}
				case []any:
					if segment[3] == "*" {
						next = append(next, value...)
					} else if i, err := strconv.Atoi(segment[2]); err == nil && i < len(value) {
						next = append(next, value[i])
					}
				}
			}
			values = next
		}
		return values
	}, len(path)
}

var (
	fieldPattern = regexp.MustCompile(`(?:"(?:[^"\\]|\\.)*"|%[^%]*%|[^,"%])+`)
	fieldName    = regexp.MustCompile(`^\w+`)
	messageField = regexp.MustCompile(`\[([^\]]*)\]|"([^"]*)"|(\S+)`)
)

func nameSelector(text string) (func(any) []any, int) {
	name := fieldName.FindString(text)
	return func(event any) []any {
		if value, ok := event.(map[string]any)[name]; ok {
			return []any{value}
		}
		return nil
	}, len(name)
}

// compileFields compiles the inside of a pattern for space-delimited messages.
func compileFields(text string) (pattern, error) {
	var names []string
	var conditions []condition
	ellipsis := -1
	for i, field := range fieldPattern.FindAllString(text, -1) {
		field = strings.TrimSpace(field)
		name := fieldName.FindString(field)
		switch {
		case field == "..." && ellipsis < 0:
			ellipsis = i
		case name == "":
			return nil, invalidTerm(field)
		case name != field:
			c, err := compileCondition(field, nameSelector)
			if err != nil {
				return nil, err
			}
			conditions = append(conditions, c)
		}
		names = append(names, name)
	}
	if len(names) == 0 {
		return nil, invalidTerm("[]")
	}
	return func(message string) bool {
		found := messageField.FindAllStringSubmatchIndex(message, -1)
		fields := map[string]any{}
		read := func(name string, i int) {
			for group := 2; group < len(found[i]); group += 2 {
				if found[i][group] >= 0 {
					fields[name] = message[found[i][group]:found[i][group+1]]
				}
			}
		}
		if ellipsis >= 0 {
			after := len(names) - ellipsis - 1
			if len(found) < ellipsis+after {
				return false
			}
			for i, name := range names[:ellipsis] {
				read(name, i)
			}
			for i, name := range names[ellipsis+1:] {
				read(name, len(found)-after+i)
			}
		} else {
			if len(found) < len(names) {
				return false
			}
			for i, name := range names {
				read(name, i)
			}
			if last := len(names) - 1; len(found) > len(names) { // the last field takes the rest
				fields[names[last]] = message[found[last][0]:]
			}
		}
		return !slices.ContainsFunc(conditions, func(c condition) bool { return !c(fields) })
	}, nil
}
