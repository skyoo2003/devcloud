// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"slices"
	"strings"
)

var (
	errMissingAttribute = exprError("The provided expression refers to an attribute that does not exist in the item")
	errOperandType      = exprError("An operand in the update expression has an incorrect data type")
)

// update is a parsed UpdateExpression.
type update struct {
	sets    []setAction
	adds    []setAction
	deletes []setAction
	removes []docPath
}

type setAction struct {
	path  docPath
	value operand
}

func (u *update) paths() []docPath {
	paths := slices.Clone(u.removes)
	for _, a := range slices.Concat(u.sets, u.adds, u.deletes) {
		paths = append(paths, a.path)
	}
	return paths
}

// parseUpdate reads the clauses of an update. PartiQL may repeat a clause, and
// ends them with WHERE.
func (p *exprParser) parseUpdate() *update {
	p.updating = true
	u := &update{}
	seen := map[string]bool{}
	for first := true; first || (p.peek().kind != tokEOF && !p.atWord("WHERE")); first = false {
		clause := strings.ToUpper(p.peek().val)
		if p.peek().kind != tokIdent || (clause != "SET" && clause != "REMOVE" && (p.partiql || (clause != "ADD" && clause != "DELETE"))) {
			p.unexpected()
		}
		if seen[clause] && !p.partiql {
			p.fail("The %q section can only be used once in an update expression;", clause)
		}
		seen[clause] = true
		p.next()
		for {
			path := p.path()
			switch clause {
			case "SET":
				p.expect("=")
				u.sets = append(u.sets, setAction{path, p.sum()})
			case "REMOVE":
				u.removes = append(u.removes, path)
			case "ADD":
				v := p.literal()
				p.requireType(clause, v, "N", "SS", "NS", "BS")
				u.adds = append(u.adds, setAction{path, v})
			case "DELETE":
				v := p.literal()
				p.requireType(clause, v, "SS", "NS", "BS")
				u.deletes = append(u.deletes, setAction{path, v})
			}
			if !p.accept(",") {
				break
			}
		}
	}
	if err := checkDisjoint(u.paths()); err != nil {
		p.fail("%s", err)
	}
	return u
}

// sum reads the right-hand side of SET: an operand, or two joined by + or -.
func (p *exprParser) sum() operand {
	left := p.operand()
	op := p.peek().val
	if !p.accept("+") && !p.accept("-") {
		return left
	}
	right := p.operand()
	p.requireType(op, left, "N")
	p.requireType(op, right, "N")
	return operand{eval: func(item Item) (*AttributeValue, error) {
		a, b, err := evalPair(item, left, right)
		if err != nil {
			return nil, err
		}
		if a.N == nil || b.N == nil {
			return nil, errOperandType
		}
		return addNumbers(*a.N, *b.N, op == "-")
	}}
}

func evalPair(item Item, left, right operand) (a, b *AttributeValue, err error) {
	if a, err = left.eval(item); err != nil {
		return nil, nil, err
	}
	if b, err = right.eval(item); err != nil {
		return nil, nil, err
	}
	if a == nil || b == nil {
		return nil, nil, errMissingAttribute
	}
	return a, b, nil
}

// apply returns prior with the update made, or a new item with the given key if
// prior is nil. It leaves prior as it was: every value is computed from it.
func (u *update) apply(prior *Item, key Item) (Item, error) {
	base, old := key, Item(nil) // a missing item has no attributes, not even its key
	if prior != nil {
		base, old = *prior, *prior
	}
	item := Item(cloneValue(&AttributeValue{M: base}).M)

	type write struct {
		path  docPath
		value *AttributeValue
	}
	var writes []write
	for _, a := range u.sets {
		v, err := a.value.eval(old)
		if err == nil && v == nil {
			err = errMissingAttribute
		}
		if err != nil {
			return nil, err
		}
		writes = append(writes, write{a.path, v})
	}
	for _, a := range u.adds {
		have, v := a.path.get(old), a.value.literal
		var err error
		switch {
		case have == nil && v.N != nil:
			v, err = addNumbers("0", *v.N, false)
		case have == nil:
		case typeOf(have) != typeOf(v):
			err = errOperandType
		case v.N != nil:
			v, err = addNumbers(*have.N, *v.N, false)
		default:
			members := elements(have)
			for _, m := range elements(v) {
				if !hasElement(have, m) {
					members = append(members, m)
				}
			}
			v = setOf(members)
		}
		if err != nil {
			return nil, err
		}
		writes = append(writes, write{a.path, v})
	}
	var removes []docPath
	if prior != nil {
		removes = slices.Clone(u.removes)
		for _, a := range u.deletes {
			have := a.path.get(old)
			if have == nil {
				removes = append(removes, a.path) // reports an invalid path
				continue
			}
			if typeOf(have) != typeOf(a.value.literal) {
				return nil, errOperandType
			}
			left := slices.DeleteFunc(elements(have), func(m *AttributeValue) bool { return hasElement(a.value.literal, m) })
			if len(left) == 0 {
				removes = append(removes, a.path) // a set cannot be empty
			} else {
				writes = append(writes, write{a.path, setOf(left)})
			}
		}
	}

	// Elements past the end of a list are appended in index order. Removing the
	// last elements first keeps the other indexes valid.
	slices.SortFunc(writes, func(a, b write) int { return comparePaths(a.path, b.path) })
	slices.SortFunc(removes, func(a, b docPath) int { return comparePaths(b, a) })
	for _, w := range writes {
		if err := w.path.set(item, w.value); err != nil {
			return nil, err
		}
	}
	for _, path := range removes {
		if err := path.remove(item); err != nil {
			return nil, err
		}
	}
	return item, nil
}

// updater returns a function that makes the item u leaves of a prior one, without
// storing it.
func (p *DynamoDBProvider) updater(tableName string, key Item, u *update) func(*Item) (Item, error) {
	return func(prior *Item) (Item, error) {
		table, err := p.store.GetTable(tableName)
		if err != nil {
			return nil, err
		}
		for _, path := range u.paths() {
			if slices.Contains(tableKeyNames(table), path[0].name) {
				return nil, exprErrorf("One or more parameter values were invalid: Cannot update attribute %s. This attribute is part of the key", path[0].name)
			}
		}
		return u.apply(prior, key)
	}
}
