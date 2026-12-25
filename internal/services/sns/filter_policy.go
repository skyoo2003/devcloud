// SPDX-License-Identifier: Apache-2.0
package sns

import (
	"encoding/json"
	"log/slog"
	"math"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Limits from https://docs.aws.amazon.com/sns/latest/dg/subscription-filter-policy-constraints.html
const (
	maxFilterPolicyBytes        = 256 << 10
	maxFilterPolicyKeys         = 5
	maxFilterPolicyCombinations = 150
	maxFilterPolicyWildcards    = 3
	maxFilterPolicyNumber       = 1e9
)

var filterPolicyKeywords = []string{"exists", "prefix", "suffix", "equals-ignore-case", "wildcard", "cidr", "numeric", "anything-but"}

// checkSubscriptionAttribute validates attrs after key was set. An empty filter
// policy removes the policy.
func checkSubscriptionAttribute(attrs map[string]string, key string) error {
	switch key {
	case "RawMessageDelivery":
		if v := attrs[key]; !strings.EqualFold(v, "true") && !strings.EqualFold(v, "false") {
			return invalidSNS("RawMessageDelivery must be true or false")
		}
	case "FilterPolicy", "FilterPolicyScope":
		policy, e := parseFilterPolicy(attrs["FilterPolicy"], attrs["FilterPolicyScope"])
		if e != nil {
			return e
		}
		if len(policy) == 0 {
			delete(attrs, "FilterPolicy")
		}
	}
	return nil
}

func parseFilterPolicy(raw, scope string) (map[string]any, error) {
	if scope != "" && scope != "MessageAttributes" && scope != "MessageBody" {
		return nil, invalidSNS("FilterPolicyScope must be MessageAttributes or MessageBody")
	}
	if raw == "" {
		return nil, nil
	}
	if len(raw) > maxFilterPolicyBytes || !utf8.ValidString(raw) {
		return nil, invalidSNS("FilterPolicy must be UTF-8 of at most 256 KB")
	}
	var policy map[string]any
	if json.Unmarshal([]byte(raw), &policy) != nil || policy == nil {
		return nil, invalidSNS("FilterPolicy must be a JSON object")
	}
	if len(policy) == 0 {
		return policy, nil
	}
	keys, combinations, e := checkFilterPolicy(policy, 1, scope == "MessageBody")
	if e != nil {
		return nil, e
	}
	if keys > maxFilterPolicyKeys {
		return nil, invalidSNS("FilterPolicy can have at most 5 keys")
	}
	if combinations > maxFilterPolicyCombinations {
		return nil, invalidSNS("FilterPolicy is too complex: at most 150 value combinations")
	}
	return policy, nil
}

// checkFilterPolicy counts leaf keys and value combinations as AWS documents:
// a nested key's values weigh its depth, and $or branches add up.
func checkFilterPolicy(policy map[string]any, depth int, nested bool) (keys, combinations int, err error) {
	if len(policy) == 0 {
		return 0, 0, invalidSNS("FilterPolicy cannot contain an empty object")
	}
	combinations = 1
	for name, value := range policy {
		k, n := 1, 0
		if branches := orBranches(name, value); branches != nil {
			k = 0
			for _, branch := range branches {
				branchKeys, branchCombinations, e := checkFilterPolicy(branch, depth, nested)
				if e != nil {
					return 0, 0, e
				}
				k, n = k+branchKeys, n+branchCombinations
			}
		} else {
			switch v := value.(type) {
			case []any:
				if len(v) == 0 {
					return 0, 0, invalidSNS("FilterPolicy cannot contain an empty array")
				}
				for _, condition := range v {
					if !validCondition(condition) {
						return 0, 0, invalidSNS("FilterPolicy has an invalid condition for " + strconv.Quote(name))
					}
				}
				n = len(v) * depth
			case map[string]any:
				if !nested {
					return 0, 0, invalidSNS("FilterPolicy can be nested only when FilterPolicyScope is MessageBody")
				}
				var e error
				if k, n, e = checkFilterPolicy(v, depth+1, nested); e != nil {
					return 0, 0, e
				}
			default:
				return 0, 0, invalidSNS("FilterPolicy value for " + strconv.Quote(name) + " must be an object or an array")
			}
		}
		keys += k
		combinations = min(combinations*n, maxFilterPolicyCombinations+1)
	}
	return keys, combinations, nil
}

// orBranches returns nil when "$or" is an ordinary name: AWS wants at least two
// objects, none with an operator as a field name.
func orBranches(name string, value any) []map[string]any {
	list, ok := value.([]any)
	if name != "$or" || !ok || len(list) < 2 {
		return nil
	}
	branches := make([]map[string]any, len(list))
	for i, v := range list {
		if branches[i], ok = v.(map[string]any); !ok {
			return nil
		}
		for key := range branches[i] {
			if slices.Contains(filterPolicyKeywords, key) {
				return nil
			}
		}
	}
	return branches
}

func validCondition(condition any) bool {
	operators, ok := condition.(map[string]any)
	if !ok {
		_, isArray := condition.([]any)
		return !isArray
	}
	if len(operators) != 1 {
		return false
	}
	for operator, arg := range operators {
		text, isText := arg.(string)
		switch operator {
		case "exists":
			_, ok := arg.(bool)
			return ok
		case "prefix", "suffix", "equals-ignore-case":
			return isText
		case "wildcard":
			return isText && strings.Count(text, "*") <= maxFilterPolicyWildcards
		case "cidr":
			_, e := netip.ParsePrefix(text)
			return e == nil
		case "numeric":
			return validNumericCondition(arg)
		case "anything-but":
			switch v := arg.(type) {
			case string, float64:
				return true
			case []any:
				return len(v) > 0 && !slices.ContainsFunc(v, func(x any) bool {
					_, isText := x.(string)
					_, isNumber := x.(float64)
					return !isText && !isNumber
				})
			case map[string]any:
				for _, inner := range []string{"prefix", "suffix", "wildcard"} {
					if _, ok := v[inner]; ok {
						return validCondition(v)
					}
				}
			}
		}
	}
	return false
}

// validNumericCondition accepts one comparison, or a lower then an upper bound.
func validNumericCondition(arg any) bool {
	args, _ := arg.([]any)
	if len(args) != 2 && len(args) != 4 {
		return false
	}
	for i := 0; i < len(args); i += 2 {
		n, ok := args[i+1].(float64)
		if !ok || math.Abs(n) > maxFilterPolicyNumber {
			return false
		}
		switch args[i] {
		case ">", ">=":
			if i == 2 {
				return false
			}
		case "<", "<=":
			if i == 0 && len(args) == 4 {
				return false
			}
		case "=":
			if len(args) == 4 {
				return false
			}
		default:
			return false
		}
	}
	return len(args) == 2 || args[1].(float64) < args[3].(float64)
}

// acceptsMessage applies the subscription's filter policy to the published
// attributes or to the message its protocol would receive.
func (s Subscription) acceptsMessage(attributes map[string]PublishAttribute, message string) bool {
	scope := s.Attributes["FilterPolicyScope"]
	policy, e := parseFilterPolicy(s.Attributes["FilterPolicy"], scope)
	if e != nil {
		// v1.6.0 stored policies without checking them and delivered everything.
		slog.Warn("SNS ignores an invalid stored filter policy", "subscription", s.ARN, "error", e)
		return true
	}
	if len(policy) == 0 {
		return true
	}
	if scope == "MessageBody" {
		var body map[string]any
		return json.Unmarshal([]byte(message), &body) == nil && body != nil && matchFilterPolicy(policy, body)
	}
	values := map[string]any{}
	for name, a := range attributes {
		switch base, _, _ := strings.Cut(a.DataType, "."); {
		case a.DataType == "String.Array":
			var list []any
			_ = json.Unmarshal([]byte(a.StringValue), &list) // checked on publish
			values[name] = list
		case base == "String":
			values[name] = a.StringValue
		case base == "Number":
			values[name], _ = strconv.ParseFloat(a.StringValue, 64) // checked on publish
		}
	}
	return len(values) > 0 && matchFilterPolicy(policy, values)
}

// matchFilterPolicy expects a policy that parseFilterPolicy accepted.
func matchFilterPolicy(policy, message map[string]any) bool {
	for name, value := range policy {
		matched := false
		if branches := orBranches(name, value); branches != nil {
			matched = slices.ContainsFunc(branches, func(branch map[string]any) bool { return matchFilterPolicy(branch, message) })
		} else if conditions, ok := value.([]any); ok {
			var leaves []any
			if v, present := message[name]; present {
				leaves = leafValues(v)
			}
			matched = slices.ContainsFunc(conditions, func(condition any) bool { return matchCondition(condition, leaves) })
		} else {
			matched = matchNested(value.(map[string]any), message[name])
		}
		if !matched {
			return false
		}
	}
	return true
}

// leafValues flattens arrays. Objects are not leaves, so operators skip them.
func leafValues(value any) []any {
	switch v := value.(type) {
	case map[string]any:
		return nil
	case []any:
		var leaves []any
		for _, element := range v {
			leaves = append(leaves, leafValues(element)...)
		}
		return leaves
	}
	return []any{value}
}

func matchNested(policy map[string]any, value any) bool {
	switch v := value.(type) {
	case map[string]any:
		return matchFilterPolicy(policy, v)
	case []any:
		if len(v) > 0 {
			return slices.ContainsFunc(v, func(element any) bool { return matchNested(policy, element) })
		}
	}
	return matchFilterPolicy(policy, nil)
}

func matchCondition(condition any, leaves []any) bool {
	if operators, ok := condition.(map[string]any); ok && operators["exists"] == false {
		return len(leaves) == 0
	}
	return slices.ContainsFunc(leaves, func(leaf any) bool { return matchLeaf(condition, leaf) })
}

func matchLeaf(condition, leaf any) bool {
	operators, ok := condition.(map[string]any)
	if !ok {
		return condition == leaf
	}
	text, isText := leaf.(string)
	for operator, arg := range operators {
		switch operator {
		case "exists":
			return leaf != nil && leaf != ""
		case "prefix":
			return isText && strings.HasPrefix(text, arg.(string))
		case "suffix":
			return isText && strings.HasSuffix(text, arg.(string))
		case "equals-ignore-case":
			return isText && strings.EqualFold(text, arg.(string))
		case "wildcard":
			pattern := strings.ReplaceAll(regexp.QuoteMeta(arg.(string)), `\*`, `.*`)
			return isText && regexp.MustCompile(`(?s)^`+pattern+`$`).MatchString(text)
		case "cidr":
			address, e := netip.ParseAddr(text)
			return e == nil && netip.MustParsePrefix(arg.(string)).Contains(address)
		case "numeric":
			number, isNumber := leaf.(float64)
			return isNumber && matchNumeric(arg.([]any), number)
		case "anything-but":
			if list, ok := arg.([]any); ok {
				return !slices.Contains(list, leaf)
			}
			return !matchLeaf(arg, leaf)
		}
	}
	return false
}

func matchNumeric(args []any, n float64) bool {
	for i := 0; i < len(args); i += 2 {
		bound, ok := args[i+1].(float64), false
		switch args[i] {
		case "=":
			ok = n == bound
		case "<":
			ok = n < bound
		case "<=":
			ok = n <= bound
		case ">":
			ok = n > bound
		case ">=":
			ok = n >= bound
		}
		if !ok {
			return false
		}
	}
	return true
}
