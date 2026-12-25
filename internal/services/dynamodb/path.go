// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

var errInvalidPath = exprError("The document path provided in the update expression is invalid for update")

// pathPart is one step of a document path: a map key or a list index.
type pathPart struct {
	name    string
	index   int
	isIndex bool
}

// child returns nil if av has no such element.
func (p pathPart) child(av *AttributeValue) *AttributeValue {
	switch {
	case av == nil:
		return nil
	case !p.isIndex:
		return av.M[p.name]
	case p.index < len(av.L):
		return av.L[p.index]
	}
	return nil
}

// docPath is a document path such as a.b[0].c, with its placeholders resolved.
type docPath []pathPart

func (p docPath) String() string {
	parts := make([]string, len(p))
	for i, part := range p {
		parts[i] = part.name
		if part.isIndex {
			parts[i] = fmt.Sprintf("[%d]", part.index)
		}
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// get returns nil if the item has nothing at p.
func (p docPath) get(item Item) *AttributeValue {
	av := &AttributeValue{M: item}
	for _, part := range p {
		av = part.child(av)
	}
	return av
}

// parent returns the map or list that holds the last step of p.
func (p docPath) parent(item Item) (*AttributeValue, pathPart, error) {
	last := p[len(p)-1]
	av := p[:len(p)-1].get(item)
	if av == nil || (last.isIndex && av.L == nil) || (!last.isIndex && av.M == nil) {
		return nil, last, errInvalidPath
	}
	return av, last, nil
}

// set replaces what is at p. An index past the end of a list appends.
func (p docPath) set(item Item, v *AttributeValue) error {
	parent, last, err := p.parent(item)
	switch {
	case err != nil:
		return err
	case !last.isIndex:
		parent.M[last.name] = v
	case last.index < len(parent.L):
		parent.L[last.index] = v
	default:
		parent.L = append(parent.L, v)
	}
	return nil
}

// remove does nothing if the map or list has no such element.
func (p docPath) remove(item Item) error {
	parent, last, err := p.parent(item)
	switch {
	case err != nil:
		return err
	case !last.isIndex:
		delete(parent.M, last.name)
	case last.index < len(parent.L):
		parent.L = slices.Delete(parent.L, last.index, last.index+1)
	}
	return nil
}

func comparePaths(a, b docPath) int {
	return slices.CompareFunc(a, b, func(x, y pathPart) int {
		return cmp.Or(strings.Compare(x.name, y.name), cmp.Compare(x.index, y.index))
	})
}

// checkDisjoint refuses paths of which one contains another, or that need the
// same attribute to be both a map and a list.
func checkDisjoint(paths []docPath) error {
	for i, b := range paths {
		for _, a := range paths[:i] {
			n := 0
			for n < len(a) && n < len(b) && a[n] == b[n] {
				n++
			}
			problem := "overlap"
			if n < len(a) && n < len(b) {
				if a[n].isIndex == b[n].isIndex {
					continue
				}
				problem = "conflict"
			}
			return exprErrorf("Two document paths %s with each other; must remove or rewrite one of these paths; path one: %s, path two: %s", problem, a, b)
		}
	}
	return nil
}

// project returns a new item with only what is at paths, each at its place.
// List elements close up, in index order. No paths select the whole item.
func project(item Item, paths []docPath) Item {
	if len(paths) == 0 {
		return item
	}
	if out := pick(&AttributeValue{M: item}, slices.SortedFunc(slices.Values(paths), comparePaths)); out != nil {
		return out.M
	}
	return Item{}
}

// pick takes sorted, disjoint paths. It returns nil if av has none of them.
func pick(av *AttributeValue, paths []docPath) *AttributeValue {
	if av == nil || len(paths[0]) == 0 {
		return av
	}
	var out *AttributeValue
	for len(paths) > 0 {
		part := paths[0][0]
		var rest []docPath
		for len(paths) > 0 && paths[0][0] == part {
			rest = append(rest, paths[0][1:])
			paths = paths[1:]
		}
		found := pick(part.child(av), rest)
		if found == nil {
			continue
		}
		if out == nil {
			out = &AttributeValue{}
		}
		if part.isIndex {
			out.L = append(out.L, found)
			continue
		}
		if out.M == nil {
			out.M = Item{}
		}
		out.M[part.name] = found
	}
	return out
}
