// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// ---- Tokenizer ----

type tokenKind int

const (
	tokIdent    tokenKind = iota // attribute name, function name or keyword
	tokValue                     // :val
	tokNameRef                   // #name
	tokNumber                    // list index, or a PartiQL number
	tokSymbol                    // operator or punctuation
	tokUnknown                   // a character that no expression can contain
	tokString                    // 'text', PartiQL only
	tokQuoted                    // "name", PartiQL only
	tokPosition                  // ?, PartiQL only
	tokEOF
)

type token struct {
	kind       tokenKind
	val        string
	start, end int
}

var (
	// The groups follow the order of the token kinds.
	expressionTokens = regexp.MustCompile(`^(?:([A-Za-z][A-Za-z0-9_]*)|(:[A-Za-z0-9_]+)|(#[A-Za-z0-9_]+)|([0-9]+)|(<>|<=|>=|[=<>(),.\[\]+-])|(.))`)
	// PartiQL has no :placeholders, and a colon before a value in a tuple.
	partiQLTokens = regexp.MustCompile(`^(?:([A-Za-z_][A-Za-z0-9_]*)|([^\x00-\x{10FFFF}])|(#[A-Za-z0-9_]+)|([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)|(<>|<=|>=|[=<>(),.\[\]{}:+-])|([^'"?])|('(?:[^']|'')*')|("(?:[^"]|"")*")|(\?))`)
)

func tokenize(src string, syntax *regexp.Regexp) []token {
	var tokens []token
	for pos := 0; ; {
		pos += len(src[pos:]) - len(strings.TrimLeftFunc(src[pos:], unicode.IsSpace))
		if pos == len(src) {
			return append(tokens, token{tokEOF, "<EOF>", pos, pos})
		}
		tok := token{tokUnknown, src[pos : pos+1], pos, pos + 1}
		if m := syntax.FindStringSubmatchIndex(src[pos:]); m != nil {
			for kind := 0; 2*kind+2 < len(m); kind++ {
				if m[2*kind+2] >= 0 {
					tok = token{tokenKind(kind), src[pos : pos+m[1]], pos, pos + m[1]}
				}
			}
		}
		if tok.kind == tokString || tok.kind == tokQuoted {
			quote := tok.val[:1]
			tok.val = strings.ReplaceAll(tok.val[1:len(tok.val)-1], quote+quote, quote)
		}
		tokens = append(tokens, tok)
		pos = tok.end
	}
}

// ---- Request parameters ----

// exprParams holds the placeholders of one request, which all its expressions
// share, and the first error found while reading them.
type exprParams struct {
	names  map[string]string
	values map[string]*AttributeValue
	used   map[string]bool // a name starts with # and a value with :
	err    error
}

func newExprParams(names map[string]string, values map[string]*AttributeValue) *exprParams {
	x := &exprParams{names: names, values: values, used: map[string]bool{}}
	for _, k := range slices.Sorted(maps.Keys(values)) {
		if err := validateValue(values[k]); err != nil {
			x.err = exprErrorf("ExpressionAttributeValues contains invalid value: %s for key %s", err, k)
			break
		}
	}
	return x
}

// exprError is an error in an expression, in the words DynamoDB uses.
type exprError string

func (e exprError) Error() string { return string(e) }

func exprErrorf(format string, args ...any) error {
	return exprError(fmt.Sprintf(format, args...))
}

// parse runs read over an expression. It does nothing for an empty expression
// or after an error.
func (x *exprParams) parse(kind, src string, read func(*exprParser)) {
	if src == "" || x.err != nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(exprError)
			if !ok {
				panic(r)
			}
			x.err = exprErrorf("Invalid %s: %s", kind, string(e))
		}
	}()
	p := &exprParser{params: x, src: src, tokens: tokenize(src, expressionTokens)}
	read(p)
	p.expectEnd()
}

// condition returns nil for an empty expression.
func (x *exprParams) condition(kind, src string) (c condition) {
	x.parse(kind, src, func(p *exprParser) { c = p.parseOr() })
	return c
}

// update returns an update that changes nothing for an empty expression.
func (x *exprParams) update(src string) *update {
	u := &update{}
	x.parse("UpdateExpression", src, func(p *exprParser) { u = p.parseUpdate() })
	return u
}

// projection returns no paths for an empty expression.
func (x *exprParams) projection(src string) (paths []docPath) {
	x.parse("ProjectionExpression", src, func(p *exprParser) {
		for {
			paths = append(paths, p.path())
			if !p.accept(",") {
				break
			}
		}
		if err := checkDisjoint(paths); err != nil {
			p.fail("%s", err)
		}
	})
	return paths
}

// finish returns the first error, once every expression of the request is read.
func (x *exprParams) finish() error {
	if x.err != nil {
		return x.err
	}
	if err := unused("ExpressionAttributeNames", x.names, x.used); err != nil {
		return err
	}
	return unused("ExpressionAttributeValues", x.values, x.used)
}

func unused[V any](field string, given map[string]V, used map[string]bool) error {
	var extra []string
	for _, k := range slices.Sorted(maps.Keys(given)) {
		if !used[k] {
			extra = append(extra, k)
		}
	}
	if extra == nil {
		return nil
	}
	return exprErrorf("Value provided in %s unused in expressions: keys: {%s}", field, strings.Join(extra, ", "))
}

// ---- Parser ----

type exprParser struct {
	params *exprParams
	src    string
	tokens []token
	pos    int

	updating   bool // size is only for conditions, the other functions only for updates
	partiql    bool
	arguments  []*AttributeValue // values for each ? still to come
	equalities []equality        // what a PartiQL condition requires of attributes, whatever else it says
}

type equality struct {
	name  string
	value *AttributeValue
}

// condition is a parsed condition or filter. A nil condition always holds.
type condition func(Item) bool

func (c condition) holds(item Item) bool { return c == nil || c(item) }

// operand is a value, a document path or a function of them.
type operand struct {
	literal *AttributeValue // set only for a value
	path    docPath         // set only for a document path
	eval    func(Item) (*AttributeValue, error)
}

// value returns nil if the item lacks the attribute. Only the operands of an
// update can fail.
func (o operand) value(item Item) *AttributeValue {
	v, _ := o.eval(item)
	return v
}

// fail stops the parse. exprParams.parse turns it into an error.
func (p *exprParser) fail(format string, args ...any) {
	panic(exprError(fmt.Sprintf(format, args...)))
}

func (p *exprParser) unexpected() {
	near := p.src[p.tokens[max(p.pos-1, 0)].start:p.tokens[min(p.pos+1, len(p.tokens)-1)].end]
	p.fail("Syntax error; token: %q, near: %q", p.peek().val, near)
}

func (p *exprParser) peek() token { return p.tokens[p.pos] }

func (p *exprParser) next() token {
	tok := p.peek()
	if tok.kind != tokEOF {
		p.pos++
	}
	return tok
}

func (p *exprParser) accept(symbol string) bool {
	if tok := p.peek(); tok.kind != tokSymbol || tok.val != symbol {
		return false
	}
	p.pos++
	return true
}

func (p *exprParser) expect(symbol string) {
	if !p.accept(symbol) {
		p.unexpected()
	}
}

func (p *exprParser) expectEnd() {
	if p.peek().kind != tokEOF {
		p.unexpected()
	}
}

func (p *exprParser) atWord(word string) bool {
	return p.peek().kind == tokIdent && strings.EqualFold(p.peek().val, word)
}

func (p *exprParser) acceptWord(word string) bool {
	if !p.atWord(word) {
		return false
	}
	p.pos++
	return true
}

// atFunction reports whether a name and an opening parenthesis come next.
func (p *exprParser) atFunction() bool {
	return p.peek().kind == tokIdent && p.tokens[p.pos+1].kind == tokSymbol && p.tokens[p.pos+1].val == "("
}

func (p *exprParser) name() string {
	tok := p.peek()
	switch tok.kind {
	case tokIdent, tokQuoted:
	case tokNameRef:
		name, ok := p.params.names[tok.val]
		if !ok {
			p.fail("An expression attribute name used in the document path is not defined; attribute name: %s", tok.val)
		}
		p.params.used[tok.val] = true
		tok.val = name
	default:
		p.unexpected()
	}
	p.pos++
	return tok.val
}

func (p *exprParser) path() docPath {
	path := docPath{{name: p.name()}}
	for {
		switch {
		case p.accept("."):
			path = append(path, pathPart{name: p.name()})
		case p.accept("["):
			index, err := strconv.Atoi(p.peek().val)
			if p.peek().kind != tokNumber || err != nil {
				p.unexpected()
			}
			p.pos++
			p.expect("]")
			path = append(path, pathPart{index: index, isIndex: true})
		default:
			return path
		}
	}
}

// literal reads a value: a placeholder, or a constant in PartiQL.
func (p *exprParser) literal() operand {
	var v *AttributeValue
	tok := p.peek()
	switch {
	case tok.kind == tokValue && !p.partiql:
		if v = p.params.values[tok.val]; v == nil {
			p.fail("An expression attribute value used in expression is not defined; attribute value: %s", tok.val)
		}
		p.params.used[tok.val] = true
		p.pos++
	case p.partiql:
		v = p.constant()
	default:
		p.unexpected()
	}
	return operand{literal: v, eval: func(Item) (*AttributeValue, error) { return v, nil }}
}

// operand reads what an update or a comparison can use as a value.
func (p *exprParser) operand() operand {
	if p.atFunction() {
		return p.function()
	}
	if kind := p.peek().kind; kind == tokIdent && !p.atConstant() || kind == tokNameRef || kind == tokQuoted {
		path := p.path()
		return operand{path: path, eval: func(item Item) (*AttributeValue, error) { return path.get(item), nil }}
	}
	return p.literal()
}

// function reads a function that returns a value.
func (p *exprParser) function() operand {
	name := p.next().val
	if p.partiql {
		name = strings.ToLower(name)
	}
	if (name == "size" && p.updating) || ((name == "if_not_exists" || name == "list_append") && !p.updating) {
		p.fail("The function is not allowed in this expression; function: %s", name)
	}
	p.expect("(")
	var out operand
	switch name {
	case "size":
		path := p.path()
		out.eval = func(item Item) (*AttributeValue, error) { return sizeOf(path.get(item)), nil }
	case "if_not_exists":
		path := p.path()
		p.expect(",")
		otherwise := p.operand()
		out.eval = func(item Item) (*AttributeValue, error) {
			if v := path.get(item); v != nil {
				return v, nil
			}
			return otherwise.eval(item)
		}
	case "list_append":
		left := p.operand()
		p.expect(",")
		right := p.operand()
		p.requireType(name, left, "L")
		p.requireType(name, right, "L")
		out.eval = func(item Item) (*AttributeValue, error) {
			a, b, err := evalPair(item, left, right)
			if err != nil {
				return nil, err
			}
			if a.L == nil || b.L == nil {
				return nil, errOperandType
			}
			return &AttributeValue{L: append(slices.Clone(a.L), b.L...)}, nil
		}
	default:
		p.fail("Invalid function name; function: %s", name)
	}
	p.expect(")")
	return out
}

// requireType refuses a value whose type op cannot use. The type of an
// attribute is known only when the expression runs.
func (p *exprParser) requireType(op string, o operand, types ...string) {
	if typ := typeOf(o.literal); o.literal != nil && !slices.Contains(types, typ) {
		p.fail("Incorrect operand type for operator or function; operator or function: %s, operand type: %s", op, typ)
	}
}

func (p *exprParser) parseOr() condition {
	required := len(p.equalities)
	left := p.parseAnd()
	for p.acceptWord("OR") {
		a, b := left, p.parseAnd()
		p.equalities = p.equalities[:required]
		left = func(item Item) bool { return a(item) || b(item) }
	}
	return left
}

func (p *exprParser) parseAnd() condition {
	left := p.parseNot()
	for p.acceptWord("AND") {
		a, b := left, p.parseNot()
		left = func(item Item) bool { return a(item) && b(item) }
	}
	return left
}

func (p *exprParser) parseNot() condition {
	if p.acceptWord("NOT") {
		required := len(p.equalities)
		c := p.parseNot()
		p.equalities = p.equalities[:required]
		return func(item Item) bool { return !c(item) }
	}
	if p.accept("(") {
		c := p.parseOr()
		p.expect(")")
		return c
	}
	if p.atFunction() && p.peek().val != "size" {
		return p.test()
	}
	return p.comparison()
}

// test reads a function that is a condition by itself.
func (p *exprParser) test() condition {
	name := p.next().val
	p.expect("(")
	var c condition
	switch name {
	case "attribute_exists", "attribute_not_exists":
		path := p.path()
		c = func(item Item) bool { return (path.get(item) != nil) == (name == "attribute_exists") }
	case "attribute_type":
		path := p.path()
		p.expect(",")
		want := p.literal()
		p.requireType(name, want, "S")
		typ, valid := *want.literal.S, []string{"S", "SS", "N", "NS", "B", "BS", "BOOL", "NULL", "L", "M"}
		if !slices.Contains(valid, typ) {
			p.fail("Invalid attribute type name found; type: %s, valid types: {%s}", typ, strings.Join(valid, ","))
		}
		c = func(item Item) bool { return typeOf(path.get(item)) == typ }
	case "begins_with":
		left := p.operand()
		p.expect(",")
		right := p.operand()
		p.requireType(name, left, "S", "B")
		p.requireType(name, right, "S", "B")
		c = func(item Item) bool {
			a, b := left.value(item), right.value(item)
			if typ := typeOf(a); typ != typeOf(b) || (typ != "S" && typ != "B") {
				return false
			}
			if a.S != nil {
				return strings.HasPrefix(*a.S, *b.S)
			}
			return strings.HasPrefix(string(a.B), string(b.B))
		}
	case "contains":
		left := p.operand()
		p.expect(",")
		right := p.operand()
		if left.path != nil && right.path != nil && comparePaths(left.path, right.path) == 0 {
			p.fail("The first operand must be distinct from the remaining operands for this operator or function; operator: contains, first operand: %s", left.path)
		}
		c = func(item Item) bool {
			a, b := left.value(item), right.value(item)
			switch {
			case a == nil || b == nil:
				return false
			case a.S != nil && b.S != nil:
				return strings.Contains(*a.S, *b.S)
			case a.B != nil && b.B != nil:
				return strings.Contains(string(a.B), string(b.B))
			}
			return hasElement(a, b)
		}
	default:
		p.fail("Invalid function name; function: %s", name)
	}
	p.expect(")")
	return c
}

func (p *exprParser) comparison() condition {
	left := p.operand()
	switch {
	case p.acceptWord("BETWEEN"):
		low := p.operand()
		if !p.acceptWord("AND") {
			p.unexpected()
		}
		high := p.operand()
		for _, o := range []operand{left, low, high} {
			p.requireType("BETWEEN", o, "S", "N", "B")
		}
		if low.literal != nil && high.literal != nil {
			if order, ok := orderValues(low.literal, high.literal); !ok || order > 0 {
				p.fail("The BETWEEN operator requires upper bound to be greater than or equal to lower bound, and of the same type")
			}
		}
		return func(item Item) bool {
			v := left.value(item)
			return compareValues(">=", v, low.value(item)) && compareValues("<=", v, high.value(item))
		}
	case p.acceptWord("IN"):
		p.expect("(")
		choices := []operand{p.operand()}
		for p.accept(",") {
			choices = append(choices, p.operand())
		}
		p.expect(")")
		return func(item Item) bool {
			v := left.value(item)
			return slices.ContainsFunc(choices, func(o operand) bool { return equalValues(v, o.value(item)) })
		}
	}
	if p.partiql && p.acceptWord("IS") {
		return p.isType(left)
	}
	op := p.comparator()
	right := p.operand()
	if op != "=" && op != "<>" {
		p.requireType(op, left, "S", "N", "B")
		p.requireType(op, right, "S", "N", "B")
	}
	if op == "=" && len(left.path) == 1 && right.literal != nil {
		p.equalities = append(p.equalities, equality{left.path[0].name, right.literal})
	}
	return func(item Item) bool { return compareValues(op, left.value(item), right.value(item)) }
}

func (p *exprParser) comparator() string {
	switch tok := p.peek(); tok.val {
	case "=", "<>", "<", "<=", ">", ">=":
		p.pos++
		return tok.val
	}
	p.unexpected()
	return ""
}

// compareValues finds a missing attribute different from everything, and values
// of different types neither smaller nor larger.
func compareValues(op string, a, b *AttributeValue) bool {
	switch op {
	case "=":
		return equalValues(a, b)
	case "<>":
		return !equalValues(a, b)
	}
	order, ok := orderValues(a, b)
	if !ok {
		return false
	}
	switch op {
	case "<":
		return order < 0
	case "<=":
		return order <= 0
	case ">":
		return order > 0
	default:
		return order >= 0
	}
}

// sizeOf returns nil for a type that has no size.
func sizeOf(av *AttributeValue) *AttributeValue {
	var n int
	switch typeOf(av) {
	case "S":
		n = len(*av.S)
	case "B":
		n = len(av.B)
	case "M":
		n = len(av.M)
	case "L", "SS", "NS", "BS":
		n = len(elements(av))
	default:
		return nil
	}
	s := strconv.Itoa(n)
	return &AttributeValue{N: &s}
}

// ---- Key conditions ----

// keyCondition reads a KeyConditionExpression: equality on the hash key, and
// optionally one condition on the sort key.
func (x *exprParams) keyCondition(src string, hash, sortKey *KeyDef) (pk string, bounds []sortBound) {
	if src == "" && x.err == nil {
		x.err = exprError("Either the KeyConditions or KeyConditionExpression parameter must be specified in the request.")
	}
	x.parse("KeyConditionExpression", src, func(p *exprParser) {
		hasPK := false
		var read func()
		read = func() {
			if p.accept("(") {
				read()
				p.expect(")")
			} else {
				name, parsed := p.keyBounds()
				switch {
				case name == hash.Name && !hasPK && len(parsed) == 1 && parsed[0].op == "=":
					pk, hasPK = parsed[0].value, true
				case sortKey != nil && name == sortKey.Name && bounds == nil:
					bounds = parsed
				default:
					p.fail("only equality on the partition key and one condition on the sort key are supported")
				}
			}
			if p.acceptWord("AND") {
				read()
			}
		}
		read()
		p.expectEnd()
		if !hasPK {
			p.fail("no equality on the partition key %q", hash.Name)
		}
	})
	return pk, bounds
}

// keyBounds reads one condition on a key attribute.
func (p *exprParser) keyBounds() (name string, bounds []sortBound) {
	key := func() {
		path := p.path()
		if len(path) > 1 {
			p.fail("KeyConditionExpressions cannot have conditions on nested attributes")
		}
		name = path[0].name
	}
	value := func() string {
		v, err := attributeStringValue(p.literal().literal)
		if err != nil {
			p.fail("%s", err)
		}
		return v
	}
	if p.atFunction() && p.peek().val == "begins_with" {
		p.pos += 2
		key()
		p.expect(",")
		bounds = beginsWith(value())
		p.expect(")")
		return name, bounds
	}
	key()
	if p.acceptWord("BETWEEN") {
		low := value()
		if !p.acceptWord("AND") {
			p.unexpected()
		}
		return name, []sortBound{{">=", low}, {"<=", value()}}
	}
	op := p.comparator()
	if op == "<>" {
		p.fail("Unsupported operator on KeyCondition: operator: <>")
	}
	return name, []sortBound{{op, value()}}
}
