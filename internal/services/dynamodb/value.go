// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"bytes"
	"slices"
	"strings"
)

// typeOf returns the type descriptor of av, or "" if it holds no value.
func typeOf(av *AttributeValue) string {
	switch {
	case av == nil:
		return ""
	case av.S != nil:
		return "S"
	case av.N != nil:
		return "N"
	case av.B != nil:
		return "B"
	case av.BOOL != nil:
		return "BOOL"
	case av.NULL != nil:
		return "NULL"
	case av.L != nil:
		return "L"
	case av.M != nil:
		return "M"
	case av.SS != nil:
		return "SS"
	case av.NS != nil:
		return "NS"
	case av.BS != nil:
		return "BS"
	}
	return ""
}

func isSet(typ string) bool { return typ == "SS" || typ == "NS" || typ == "BS" }

// validateValue checks a value that an expression uses.
func validateValue(av *AttributeValue) error {
	typ := typeOf(av)
	switch {
	case typ == "":
		return exprError("Supplied AttributeValue is empty, must contain exactly one of the supported datatypes")
	case typ == "N":
		_, err := canonicalNumber(*av.N)
		return err
	case isSet(typ) && len(elements(av)) == 0:
		return exprError("One or more parameter values were invalid: A set may not be empty")
	}
	for _, e := range elements(av) {
		if err := validateValue(e); err != nil {
			return err
		}
	}
	for _, e := range av.M {
		if err := validateValue(e); err != nil {
			return err
		}
	}
	return nil
}

// elements returns the members of a list or a set.
func elements(av *AttributeValue) []*AttributeValue {
	out := slices.Clone(av.L)
	for _, s := range av.SS {
		out = append(out, &AttributeValue{S: &s})
	}
	for _, n := range av.NS {
		out = append(out, &AttributeValue{N: &n})
	}
	for _, b := range av.BS {
		out = append(out, &AttributeValue{B: b})
	}
	return out
}

// setOf is the inverse of elements for a set.
func setOf(members []*AttributeValue) *AttributeValue {
	out := &AttributeValue{}
	for _, m := range members {
		switch {
		case m.S != nil:
			out.SS = append(out.SS, *m.S)
		case m.N != nil:
			out.NS = append(out.NS, *m.N)
		default:
			out.BS = append(out.BS, m.B)
		}
	}
	return out
}

func hasElement(av, member *AttributeValue) bool {
	return slices.ContainsFunc(elements(av), func(e *AttributeValue) bool { return equalValues(e, member) })
}

// equalValues is false for a missing value, even next to another one.
func equalValues(a, b *AttributeValue) bool {
	typ := typeOf(a)
	if typ == "" || typ != typeOf(b) {
		return false
	}
	switch typ {
	case "BOOL":
		return *a.BOOL == *b.BOOL
	case "NULL":
		return true
	case "L":
		return slices.EqualFunc(a.L, b.L, equalValues)
	case "M":
		for k, v := range a.M {
			if !equalValues(v, b.M[k]) {
				return false
			}
		}
		return len(a.M) == len(b.M)
	case "SS", "NS", "BS":
		members := elements(a)
		return len(members) == len(elements(b)) &&
			!slices.ContainsFunc(members, func(m *AttributeValue) bool { return !hasElement(b, m) })
	}
	order, ok := orderValues(a, b)
	return ok && order == 0
}

// orderValues reports false unless both are strings, numbers or binaries.
func orderValues(a, b *AttributeValue) (int, bool) {
	typ := typeOf(a)
	if typ != typeOf(b) {
		return 0, false
	}
	switch typ {
	case "S":
		return strings.Compare(*a.S, *b.S), true
	case "N":
		return compareNumbers(*a.N, *b.N)
	case "B":
		return bytes.Compare(a.B, b.B), true
	}
	return 0, false
}

// cloneValue copies the maps and lists in av, which is all that an update
// changes in place.
func cloneValue(av *AttributeValue) *AttributeValue {
	if av == nil || (av.M == nil && av.L == nil) {
		return av
	}
	out := *av
	if av.M != nil {
		out.M = make(Item, len(av.M))
		for k, v := range av.M {
			out.M[k] = cloneValue(v)
		}
	}
	if av.L != nil {
		out.L = make([]*AttributeValue, len(av.L))
		for i, v := range av.L {
			out.L[i] = cloneValue(v)
		}
	}
	return &out
}
