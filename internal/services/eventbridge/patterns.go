// SPDX-License-Identifier: Apache-2.0
package eventbridge

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Rules follow the EventBridge user guide ("Event pattern syntax", "Comparison
// operators") and, where it is silent, AWS's own engine: github.com/aws/event-ruler.

const maxRuleCombinations = 1000

// eventPattern is a compiled pattern. It matches if any of its combinations
// does; there is more than one only when the pattern uses $or.
type eventPattern []map[string]patternField

// patternField holds what a pattern accepts at one dot-joined path.
type patternField struct {
	absent bool
	match  []valueTest
}

type valueTest func(value any) bool

// matchesEventPattern reports whether event, a JSON object, matches pattern. The
// error describes an invalid pattern or event.
func matchesEventPattern(pattern, event string) (bool, error) {
	compiled, err := compileEventPattern(pattern)
	if err != nil {
		return false, err
	}
	var value map[string]any
	if err := decodeJSON([]byte(event), &value); err != nil {
		return false, err
	}
	leaves, arrays := map[string][]eventLeaf{}, 0
	collectLeaves(value, "", nil, leaves, &arrays)
	return slices.ContainsFunc(compiled, func(fields map[string]patternField) bool {
		return combinationMatches(fields, leaves)
	}), nil
}

func compileEventPattern(pattern string) (eventPattern, error) {
	if !json.Valid([]byte(pattern)) {
		return nil, errors.New("event pattern is not valid JSON")
	}
	return compileObject([]byte(pattern), "", eventPattern{{}}, false)
}

func compileObject(raw json.RawMessage, path string, combinations eventPattern, insideOr bool) (eventPattern, error) {
	fields, err := objectFields(raw)
	if err != nil {
		return nil, errors.New("event pattern is not an object")
	}
	if len(fields) == 0 {
		return nil, errors.New("empty objects are not allowed")
	}
	for _, field := range fields {
		switch {
		case field.name == "$or":
			combinations, err = compileOr(field.value, path, combinations)
		case insideOr && isOperator(field.name):
			err = fmt.Errorf("%q cannot be a field name inside $or", field.name)
		case field.value[0] == '{':
			combinations, err = compileObject(field.value, path+field.name+".", combinations, insideOr)
		case field.value[0] == '[':
			var compiled patternField
			compiled, err = compileField(field.value)
			for i := range combinations {
				combinations[i][path+field.name] = compiled
			}
		default:
			err = fmt.Errorf("%q must be an object or an array", field.name)
		}
		if err != nil {
			return nil, err
		}
	}
	return combinations, nil
}

func compileOr(raw json.RawMessage, path string, combinations eventPattern) (eventPattern, error) {
	var branches []json.RawMessage
	if err := json.Unmarshal(raw, &branches); err != nil || len(branches) < 2 {
		return nil, errors.New("$or must be an array of at least 2 objects")
	}
	var result eventPattern
	for _, branch := range branches {
		copied := make(eventPattern, len(combinations))
		for i := range combinations {
			copied[i] = maps.Clone(combinations[i])
		}
		compiled, err := compileObject(branch, path, copied, true)
		if err != nil {
			return nil, err
		}
		if result = append(result, compiled...); len(result) > maxRuleCombinations {
			return nil, fmt.Errorf("$or results in more than %d rule combinations", maxRuleCombinations)
		}
	}
	return result, nil
}

func isOperator(name string) bool {
	switch name {
	case "prefix", "suffix", "equals-ignore-case", "anything-but", "numeric", "exists", "cidr", "wildcard":
		return true
	}
	return false
}

func compileField(raw json.RawMessage) (patternField, error) {
	var field patternField
	var values []any
	if err := decodeJSON(raw, &values); err != nil {
		return field, err
	}
	if len(values) == 0 {
		return field, errors.New("empty arrays are not allowed")
	}
	for _, want := range values {
		switch want := want.(type) {
		case []any:
			return field, errors.New("match value must be a string, number, true, false, null or an operator")
		case map[string]any:
			name, argument, err := onlyEntry(want)
			if err != nil {
				return field, err
			}
			if name == "exists" {
				exists, ok := argument.(bool)
				if !ok {
					return field, errors.New("exists must be true or false")
				}
				if exists {
					field.match = append(field.match, func(any) bool { return true })
				} else {
					field.absent = true
				}
				continue
			}
			test, err := compileOperator(name, argument)
			if err != nil {
				return field, err
			}
			field.match = append(field.match, test)
		default:
			// Numbers decode to json.Number, so 1 is not "1" and, as documented, 300 is not 300.0.
			field.match = append(field.match, func(value any) bool { return value == want })
		}
	}
	return field, nil
}

func compileOperator(name string, argument any) (valueTest, error) {
	switch name {
	case "anything-but":
		return compileAnythingBut(argument)
	case "numeric":
		return compileNumeric(argument)
	}
	ignoreCase := false
	if nested, ok := argument.(map[string]any); ok && (name == "prefix" || name == "suffix") {
		nestedName, nestedArgument, err := onlyEntry(nested)
		if err != nil || nestedName != "equals-ignore-case" {
			return nil, fmt.Errorf("%s supports only equals-ignore-case", name)
		}
		ignoreCase, argument = true, nestedArgument
	}
	if !isOperator(name) {
		return nil, fmt.Errorf("unrecognized match type %q", name)
	}
	want, ok := argument.(string)
	if !ok {
		return nil, fmt.Errorf("%s match pattern must be a string", name)
	}
	var test func(string) bool
	switch name {
	case "prefix":
		test = func(value string) bool { return strings.HasPrefix(value, want) }
	case "suffix":
		test = func(value string) bool { return strings.HasSuffix(value, want) }
	case "equals-ignore-case":
		ignoreCase = true
		test = func(value string) bool { return value == want }
	case "wildcard":
		expression, err := compileWildcard(want)
		if err != nil {
			return nil, err
		}
		test = expression.MatchString
	case "cidr":
		network, err := netip.ParsePrefix(want)
		// AWS's engine refuses a mask that covers a single address.
		if err != nil || network.IsSingleIP() {
			return nil, fmt.Errorf("malformed CIDR %q", want)
		}
		test = func(value string) bool {
			address, err := netip.ParseAddr(value)
			return err == nil && network.Contains(address)
		}
	}
	if ignoreCase {
		want = strings.ToLower(want)
	}
	return func(value any) bool {
		text, ok := value.(string)
		if ignoreCase {
			text = strings.ToLower(text)
		}
		return ok && test(text)
	}, nil
}

func compileAnythingBut(argument any) (valueTest, error) {
	operator := ""
	if nested, ok := argument.(map[string]any); ok {
		var err error
		if operator, argument, err = onlyEntry(nested); err != nil {
			return nil, err
		}
		switch operator {
		case "prefix", "suffix", "equals-ignore-case", "wildcard":
		default:
			return nil, fmt.Errorf("unsupported anything-but pattern %q", operator)
		}
	}
	values, ok := argument.([]any)
	if !ok {
		values = []any{argument}
	}
	if len(values) == 0 {
		return nil, errors.New("anything-but must not be empty")
	}
	var excluded []valueTest
	_, numbers := values[0].(json.Number)
	for _, value := range values {
		var test valueTest
		var err error
		switch value := value.(type) {
		case string:
			switch {
			case numbers:
				err = errors.New("anything-but values must be all strings or all numbers")
			case operator == "":
				test = func(got any) bool { return got == value }
			case value == "" && (operator == "prefix" || operator == "suffix"):
				err = fmt.Errorf("anything-but %s must not be empty", operator)
			default:
				test, err = compileOperator(operator, value)
			}
		case json.Number:
			if !numbers || operator != "" {
				err = errors.New("anything-but values must be all strings or all numbers")
			} else {
				test, err = compileNumeric([]any{"=", value})
			}
		default:
			err = errors.New("anything-but supports only strings and numbers")
		}
		if err != nil {
			return nil, err
		}
		excluded = append(excluded, test)
	}
	return func(value any) bool {
		return !slices.ContainsFunc(excluded, func(test valueTest) bool { return test(value) })
	}, nil
}

func compileNumeric(argument any) (valueTest, error) {
	terms, _ := argument.([]any)
	if len(terms) != 2 && len(terms) != 4 {
		return nil, errors.New("numeric must be an array of one or two comparisons")
	}
	type comparison struct {
		operator string
		limit    float64
	}
	var comparisons []comparison
	for i := 0; i < len(terms); i += 2 {
		operator, _ := terms[i].(string)
		limit, ok := exactFloat(terms[i+1])
		if !ok {
			return nil, fmt.Errorf("value of %q must be a number that a double represents exactly", operator)
		}
		switch operator {
		case "=", "<", "<=", ">", ">=":
		default:
			return nil, fmt.Errorf("unrecognized numeric operator %q", operator)
		}
		comparisons = append(comparisons, comparison{operator, limit})
	}
	if len(comparisons) == 2 {
		low, high := comparisons[0], comparisons[1]
		if low.operator[0] != '>' || high.operator[0] != '<' || low.limit >= high.limit {
			return nil, errors.New("a numeric range must be a lower limit followed by a higher upper limit")
		}
	}
	return func(value any) bool {
		number, ok := exactFloat(value)
		for _, c := range comparisons {
			switch c.operator {
			case "=":
				ok = ok && number == c.limit
			case "<":
				ok = ok && number < c.limit
			case "<=":
				ok = ok && number <= c.limit
			case ">":
				ok = ok && number > c.limit
			case ">=":
				ok = ok && number >= c.limit
			}
		}
		return ok
	}, nil
}

// exactFloat converts a JSON number, and fails for one that a double cannot
// hold: AWS rejects those in a pattern and does not compare them in an event.
func exactFloat(value any) (float64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	float, err := number.Float64()
	if err != nil {
		return 0, false
	}
	if float == 0 {
		mantissa, _, _ := strings.Cut(strings.ToLower(number.String()), "e")
		return 0, !strings.ContainsAny(mantissa, "123456789")
	}
	want, _ := new(big.Rat).SetString(number.String())
	got, _ := new(big.Rat).SetString(strconv.FormatFloat(float, 'g', -1, 64))
	return float, want != nil && want.Cmp(got) == 0
}

// shortcut: no complexity limit, AWS documents one without its value; add it if AWS publishes it.
func compileWildcard(pattern string) (*regexp.Regexp, error) {
	expression := strings.Builder{}
	expression.WriteString(`(?s)\A`)
	for i := 0; i < len(pattern); i++ {
		switch {
		case strings.HasPrefix(pattern[i:], "**"):
			return nil, errors.New("consecutive wildcard characters are not allowed")
		case pattern[i] == '*':
			expression.WriteString(".*")
		case strings.HasPrefix(pattern[i:], `\*`), strings.HasPrefix(pattern[i:], `\\`):
			i++
			expression.WriteString(regexp.QuoteMeta(pattern[i : i+1]))
		case pattern[i] == '\\':
			return nil, errors.New(`a wildcard can escape only * and \`)
		default:
			expression.WriteString(regexp.QuoteMeta(pattern[i : i+1]))
		}
	}
	expression.WriteString(`\z`)
	return regexp.Compile(expression.String())
}

// eventLeaf is a value in an event that is not an object or array. elements
// maps each array of objects above it to the index of the element it is in.
type eventLeaf struct {
	value    any
	elements map[int]int
}

func collectLeaves(value any, path string, elements map[int]int, leaves map[string][]eventLeaf, arrays *int) {
	switch value := value.(type) {
	case map[string]any:
		if path != "" {
			path += "."
		}
		for name, child := range value {
			collectLeaves(child, path+name, elements, leaves, arrays)
		}
	case []any:
		array := *arrays
		*arrays++
		for i, child := range value {
			inside := elements
			switch child.(type) {
			case map[string]any, []any:
				inside = maps.Clone(elements)
				if inside == nil {
					inside = map[int]int{}
				}
				inside[array] = i
			}
			collectLeaves(child, path, inside, leaves, arrays)
		}
	default:
		leaves[path] = append(leaves[path], eventLeaf{value, elements})
	}
}

func combinationMatches(fields map[string]patternField, leaves map[string][]eventLeaf) bool {
	var candidates [][]eventLeaf
	for path, field := range fields {
		if field.absent && len(leaves[path]) == 0 {
			continue
		}
		var matching []eventLeaf
		for _, leaf := range leaves[path] {
			if slices.ContainsFunc(field.match, func(test valueTest) bool { return test(leaf.value) }) {
				matching = append(matching, leaf)
			}
		}
		if len(matching) == 0 {
			return false
		}
		candidates = append(candidates, matching)
	}
	return consistent(candidates, nil)
}

// consistent reports whether one leaf can be taken for every field without two
// of them being in different elements of the same array.
func consistent(candidates [][]eventLeaf, elements map[int]int) bool {
	if len(candidates) == 0 {
		return true
	}
next:
	for _, leaf := range candidates[0] {
		merged := maps.Clone(leaf.elements)
		if merged == nil {
			merged = map[int]int{}
		}
		for array, index := range elements {
			if got, ok := merged[array]; ok && got != index {
				continue next
			}
			merged[array] = index
		}
		if consistent(candidates[1:], merged) {
			return true
		}
	}
	return false
}

func onlyEntry(object map[string]any) (string, any, error) {
	for name, value := range object {
		if len(object) == 1 {
			return name, value, nil
		}
	}
	return "", nil, errors.New("exactly one key is allowed in a match expression")
}

// decodeJSON decodes raw, which must hold one JSON value, and keeps numbers as written.
func decodeJSON(raw []byte, value any) error {
	if !json.Valid(raw) {
		return errors.New("invalid JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(value)
}

type objectField struct {
	name  string
	value json.RawMessage
}

// objectFields returns the fields of a JSON object in their written order.
func objectFields(raw json.RawMessage) ([]objectField, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, errors.New("not a JSON object")
	}
	var fields []objectField
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		name, _ := token.(string)
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		fields = append(fields, objectField{name, value})
	}
	return fields, nil
}
