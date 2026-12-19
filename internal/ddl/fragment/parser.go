package fragment

import (
	"slices"
	"strconv"
	"strings"
)

// shape is the set of positions an expression may fill. The grammar has no
// type system; it only tells predicates from values so that a check is a
// predicate, a default is a value, and a predicate is never a function
// argument. A column or NULL can be either on targets with a boolean type.
type shape uint8

const (
	shapeBool  shape = 1 << iota // a predicate (comparison, AND, OR, NOT, ...)
	shapeValue                   // a scalar value
	shapeAny   = shapeBool | shapeValue
)

// parser is a recursive-descent parser over one fragment's tokens. It
// accepts or refuses; it builds no tree. Every production consumes tokens
// left to right and never backtracks, so the work is linear in the token
// count and bounded by MaxDepth.
type parser struct {
	d       *dialect
	toks    []token
	pos     int
	depth   int
	columns map[string]bool
}

func (p *parser) peek() token { return p.toks[p.pos] }

func (p *parser) next() token {
	t := p.toks[p.pos]
	if t.kind != tEnd {
		p.pos++
	}
	return t
}

// isOp reports whether the current token is operator op.
func (p *parser) isOp(op string) bool {
	t := p.peek()
	return t.kind == tOp && t.text == op
}

// isWord reports whether the current token is the bare keyword w, compared
// without regard to case.
func (p *parser) isWord(w string) bool {
	t := p.peek()
	return t.kind == tWord && strings.EqualFold(t.text, w)
}

// isWordAt is isWord for the token n places ahead.
func (p *parser) isWordAt(n int, w string) bool {
	if p.pos+n >= len(p.toks) {
		return false
	}
	t := p.toks[p.pos+n]
	return t.kind == tWord && strings.EqualFold(t.text, w)
}

func (p *parser) expectOp(op string) *Refusal {
	if !p.isOp(op) {
		return refuse(CodeSyntax, p.peek().off)
	}
	p.next()
	return nil
}

func (p *parser) expectWord(w string) *Refusal {
	if !p.isWord(w) {
		return refuse(CodeSyntax, p.peek().off)
	}
	p.next()
	return nil
}

// enter and leave bound the nesting depth of the recursion.
func (p *parser) enter() *Refusal {
	p.depth++
	if p.depth > MaxDepth {
		return refuse(CodeLimit, p.peek().off)
	}
	return nil
}

func (p *parser) leave() { p.depth-- }

// need refuses an operand whose shape does not include want.
func (p *parser) need(got, want shape, off int) *Refusal {
	if got&want == 0 {
		return refuse(CodeShape, off)
	}
	return nil
}

// expr parses: or.
func (p *parser) expr() (shape, *Refusal) {
	if err := p.enter(); err != nil {
		return 0, err
	}
	defer p.leave()
	return p.or()
}

// or parses: and { OR and }.
func (p *parser) or() (shape, *Refusal) {
	off := p.peek().off
	s, err := p.and()
	if err != nil {
		return 0, err
	}
	for p.isWord("OR") {
		if err := p.need(s, shapeBool, off); err != nil {
			return 0, err
		}
		p.next()
		off = p.peek().off
		r, err := p.and()
		if err != nil {
			return 0, err
		}
		if err := p.need(r, shapeBool, off); err != nil {
			return 0, err
		}
		s = shapeBool
	}
	return s, nil
}

// and parses: not { AND not }.
func (p *parser) and() (shape, *Refusal) {
	off := p.peek().off
	s, err := p.not()
	if err != nil {
		return 0, err
	}
	for p.isWord("AND") {
		if err := p.need(s, shapeBool, off); err != nil {
			return 0, err
		}
		p.next()
		off = p.peek().off
		r, err := p.not()
		if err != nil {
			return 0, err
		}
		if err := p.need(r, shapeBool, off); err != nil {
			return 0, err
		}
		s = shapeBool
	}
	return s, nil
}

// not parses: NOT not | predicate.
func (p *parser) not() (shape, *Refusal) {
	if !p.isWord("NOT") {
		return p.predicate()
	}
	p.next()
	if err := p.enter(); err != nil {
		return 0, err
	}
	defer p.leave()
	off := p.peek().off
	if p.d.notParen {
		// MySQL's HIGH_NOT_PRECEDENCE mode changes what an unparenthesised
		// NOT applies to, so NOT takes exactly one parenthesised predicate
		// and nothing may extend it: "NOT (a) < 0" is refused.
		if err := p.expectOp("("); err != nil {
			return 0, err
		}
		s, err := p.expr()
		if err != nil {
			return 0, err
		}
		if err := p.need(s, shapeBool, off); err != nil {
			return 0, err
		}
		if err := p.expectOp(")"); err != nil {
			return 0, err
		}
		if t := p.peek(); t.kind == tOp && t.text != ")" && t.text != "," || p.isWord("IS") ||
			p.isWord("IN") || p.isWord("BETWEEN") || p.isWord("LIKE") || p.isWord("NOT") {
			return 0, refuse(CodeSyntax, t.off)
		}
		return shapeBool, nil
	}
	s, err := p.not()
	if err != nil {
		return 0, err
	}
	if err := p.need(s, shapeBool, off); err != nil {
		return 0, err
	}
	return shapeBool, nil
}

// comparisonOps are the comparison operators of every target.
var comparisonOps = []string{"=", "<>", "!=", "<", "<=", ">", ">="}

// predicate parses one comparison-level form over additive operands:
//
//	sum [ cmpop sum
//	    | IS [NOT] NULL
//	    | [NOT] IN ( sum {, sum} )
//	    | [NOT] BETWEEN sum AND sum
//	    | [NOT] LIKE 'pattern' ]
//
// Comparisons do not chain: "a < b < c" is refused.
func (p *parser) predicate() (shape, *Refusal) {
	off := p.peek().off
	s, err := p.sum()
	if err != nil {
		return 0, err
	}
	t := p.peek()
	negated := p.isWord("NOT") && (p.isWordAt(1, "IN") || p.isWordAt(1, "BETWEEN") || p.isWordAt(1, "LIKE"))
	switch {
	case t.kind == tOp && slices.Contains(comparisonOps, t.text):
		if err := p.need(s, shapeValue, off); err != nil {
			return 0, err
		}
		p.next()
		if err := p.valueOperand(); err != nil {
			return 0, err
		}
	case p.isWord("IS"):
		if err := p.need(s, shapeValue, off); err != nil {
			return 0, err
		}
		p.next()
		if p.isWord("NOT") {
			p.next()
		}
		if err := p.expectWord("NULL"); err != nil {
			return 0, err
		}
	case negated || p.isWord("IN") || p.isWord("BETWEEN") || p.isWord("LIKE"):
		if err := p.need(s, shapeValue, off); err != nil {
			return 0, err
		}
		if negated {
			p.next()
		}
		if err := p.membership(); err != nil {
			return 0, err
		}
	default:
		return s, nil
	}
	return shapeBool, nil
}

// membership parses the tail of IN, BETWEEN or LIKE after the operand.
func (p *parser) membership() *Refusal {
	switch {
	case p.isWord("IN"):
		p.next()
		if err := p.expectOp("("); err != nil {
			return err
		}
		for n := 0; ; n++ {
			if n >= maxList {
				return refuse(CodeLimit, p.peek().off)
			}
			if err := p.valueOperand(); err != nil {
				return err
			}
			if !p.isOp(",") {
				break
			}
			p.next()
		}
		return p.expectOp(")")
	case p.isWord("BETWEEN"):
		p.next()
		if err := p.valueOperand(); err != nil {
			return err
		}
		if err := p.expectWord("AND"); err != nil {
			return err
		}
		return p.valueOperand()
	default:
		p.next() // LIKE
		if p.peek().kind != tString {
			return refuse(CodeSyntax, p.peek().off)
		}
		p.next()
		return nil
	}
}

// valueOperand parses one additive operand that must be a value.
func (p *parser) valueOperand() *Refusal {
	off := p.peek().off
	s, err := p.sum()
	if err != nil {
		return err
	}
	return p.need(s, shapeValue, off)
}

// sum parses: product { (+ | - | ||) product }. "||" is only lexed on
// targets where it is string concatenation.
func (p *parser) sum() (shape, *Refusal) {
	off := p.peek().off
	s, err := p.product()
	if err != nil {
		return 0, err
	}
	for p.isOp("+") || p.isOp("-") || p.isOp("||") {
		if err := p.need(s, shapeValue, off); err != nil {
			return 0, err
		}
		p.next()
		off = p.peek().off
		r, err := p.product()
		if err != nil {
			return 0, err
		}
		if err := p.need(r, shapeValue, off); err != nil {
			return 0, err
		}
		s = shapeValue
	}
	return s, nil
}

// product parses: unary { (* | / | %) unary }.
func (p *parser) product() (shape, *Refusal) {
	off := p.peek().off
	s, err := p.unary()
	if err != nil {
		return 0, err
	}
	for p.isOp("*") || p.isOp("/") || p.isOp("%") {
		if err := p.need(s, shapeValue, off); err != nil {
			return 0, err
		}
		p.next()
		off = p.peek().off
		r, err := p.unary()
		if err != nil {
			return 0, err
		}
		if err := p.need(r, shapeValue, off); err != nil {
			return 0, err
		}
		s = shapeValue
	}
	return s, nil
}

// unary parses: (+ | -) unary | primary.
func (p *parser) unary() (shape, *Refusal) {
	if !p.isOp("+") && !p.isOp("-") {
		return p.primary()
	}
	p.next()
	if err := p.enter(); err != nil {
		return 0, err
	}
	defer p.leave()
	off := p.peek().off
	s, err := p.unary()
	if err != nil {
		return 0, err
	}
	if err := p.need(s, shapeValue, off); err != nil {
		return 0, err
	}
	return shapeValue, nil
}

// primary parses the atoms of the grammar: literals, columns, niladic
// clock words, function calls, CAST, searched CASE, PostgreSQL interval
// literals and parenthesised expressions.
func (p *parser) primary() (shape, *Refusal) {
	t := p.peek()
	switch t.kind {
	case tNumber, tString:
		p.next()
		return shapeValue, nil
	case tQuoted:
		if p.toks[p.pos+1].kind == tOp && p.toks[p.pos+1].text == "(" {
			// A quoted name can resolve to a user function.
			return 0, refuse(CodeFunction, t.off)
		}
		p.next()
		if !p.columns[t.text] {
			return 0, refuse(CodeColumn, t.off)
		}
		return p.d.columnShape, nil
	case tOp:
		if t.text != "(" {
			return 0, refuse(CodeSyntax, t.off)
		}
		p.next()
		s, err := p.expr()
		if err != nil {
			return 0, err
		}
		if err := p.expectOp(")"); err != nil {
			return 0, err
		}
		return s, nil
	case tWord:
		return p.word()
	default:
		return 0, refuse(CodeSyntax, t.off)
	}
}

// word parses a primary that starts with a bare word.
func (p *parser) word() (shape, *Refusal) {
	t := p.next()
	upper := strings.ToUpper(t.text)
	callOpen := p.isOp("(")
	adjacent := callOpen && p.peek().off == t.end
	switch {
	case upper == "NULL":
		return p.d.columnShape, nil
	case upper == "TRUE" || upper == "FALSE":
		if !p.d.booleans {
			return 0, refuse(CodeIdentifier, t.off)
		}
		return p.d.columnShape, nil
	case upper == "CASE":
		return p.caseExpr()
	case upper == "CAST":
		if !adjacent {
			return 0, refuse(CodeFunction, t.off)
		}
		return p.cast()
	case upper == "INTERVAL" && p.d.intervalLiteral:
		// PostgreSQL: INTERVAL '...'. The string's contents are the
		// engine's to parse; no field qualifiers are allowed.
		if p.peek().kind != tString {
			return 0, refuse(CodeSyntax, p.peek().off)
		}
		p.next()
		return shapeValue, nil
	}
	if _, ok := p.d.niladic[upper]; ok {
		if callOpen && p.d.niladic[upper] {
			// CURRENT_TIMESTAMP(3) and the like: one precision argument.
			if !adjacent {
				return 0, refuse(CodeFunction, t.off)
			}
			p.next()
			if err := p.precision(0, 6); err != nil {
				return 0, err
			}
			if err := p.expectOp(")"); err != nil {
				return 0, err
			}
		}
		return shapeValue, nil
	}
	if callOpen {
		if !adjacent {
			// MySQL reads "NOW ()" differently from "NOW()" unless
			// IGNORE_SPACE is set, so the grammar requires adjacency.
			return 0, refuse(CodeFunction, t.off)
		}
		return p.call(t, upper)
	}
	if reserved[upper] || p.d.reserved[upper] {
		return 0, refuse(CodeIdentifier, t.off)
	}
	name := t.text
	if p.d.foldLower {
		name = strings.ToLower(name)
	}
	if !p.columns[name] {
		return 0, refuse(CodeColumn, t.off)
	}
	return p.d.columnShape, nil
}

// call parses an allowlisted function call; the name has been consumed and
// the next token is the adjacent "(".
func (p *parser) call(name token, upper string) (shape, *Refusal) {
	fn, ok := p.d.functions[upper]
	if !ok {
		return 0, refuse(CodeFunction, name.off)
	}
	p.next() // (
	if err := p.enter(); err != nil {
		return 0, err
	}
	defer p.leave()
	n := 0
	if fn.precision {
		// NOW(3), SYSDATETIME() and the like: at most one literal
		// fractional-seconds precision.
		if !p.isOp(")") {
			if err := p.precision(0, 6); err != nil {
				return 0, err
			}
			n = 1
		}
		if n > fn.max {
			return 0, refuse(CodeFunction, name.off)
		}
		if err := p.expectOp(")"); err != nil {
			return 0, err
		}
		return shapeValue, nil
	}
	if fn.unit != nil {
		// DATEADD(day, ...), TIMESTAMPADD(DAY, ...): a fixed unit word.
		u := p.peek()
		if u.kind != tWord || !fn.unit[strings.ToLower(u.text)] {
			return 0, refuse(CodeFunction, u.off)
		}
		p.next()
		n = 1
		if n < fn.max {
			if err := p.expectOp(","); err != nil {
				return 0, err
			}
		}
	}
	if !p.isOp(")") || n < fn.min {
		for {
			if n >= maxArgs {
				return 0, refuse(CodeLimit, p.peek().off)
			}
			if err := p.valueArg(); err != nil {
				return 0, err
			}
			n++
			if !p.isOp(",") {
				break
			}
			p.next()
		}
	}
	if n < fn.min || n > fn.max || fn.even && n%2 != 0 {
		return 0, refuse(CodeFunction, name.off)
	}
	if err := p.expectOp(")"); err != nil {
		return 0, err
	}
	return shapeValue, nil
}

// valueArg parses one full expression used as a function argument, CAST
// operand or CASE result; it must be a value, never a bare predicate.
func (p *parser) valueArg() *Refusal {
	off := p.peek().off
	s, err := p.expr()
	if err != nil {
		return err
	}
	return p.need(s, shapeValue, off)
}

// cast parses CAST ( expr AS type ); CAST has been consumed and the next
// token is the adjacent "(".
func (p *parser) cast() (shape, *Refusal) {
	p.next() // (
	if err := p.enter(); err != nil {
		return 0, err
	}
	defer p.leave()
	if err := p.valueArg(); err != nil {
		return 0, err
	}
	if err := p.expectWord("AS"); err != nil {
		return 0, err
	}
	if err := p.typeName(true); err != nil {
		return 0, err
	}
	if err := p.expectOp(")"); err != nil {
		return 0, err
	}
	return shapeValue, nil
}

// caseExpr parses a searched CASE after the CASE keyword:
//
//	CASE WHEN predicate THEN value { WHEN ... } [ ELSE value ] END
//
// The simple form (CASE x WHEN 1 ...) is not part of the grammar.
func (p *parser) caseExpr() (shape, *Refusal) {
	if err := p.enter(); err != nil {
		return 0, err
	}
	defer p.leave()
	if !p.isWord("WHEN") {
		return 0, refuse(CodeSyntax, p.peek().off)
	}
	for n := 0; p.isWord("WHEN"); n++ {
		if n >= maxList {
			return 0, refuse(CodeLimit, p.peek().off)
		}
		p.next()
		off := p.peek().off
		s, err := p.expr()
		if err != nil {
			return 0, err
		}
		if err := p.need(s, shapeBool, off); err != nil {
			return 0, err
		}
		if err := p.expectWord("THEN"); err != nil {
			return 0, err
		}
		if err := p.valueArg(); err != nil {
			return 0, err
		}
	}
	if p.isWord("ELSE") {
		p.next()
		if err := p.valueArg(); err != nil {
			return 0, err
		}
	}
	if err := p.expectWord("END"); err != nil {
		return 0, err
	}
	return shapeValue, nil
}

// precision parses one unsigned integer argument within [lo, hi].
func (p *parser) precision(lo, hi int) *Refusal {
	t := p.peek()
	v, ok := integer(t)
	if !ok || v < lo || v > hi {
		return refuse(CodeSyntax, t.off)
	}
	p.next()
	return nil
}

// integer returns the value of an unsigned integer token of at most nine
// digits.
func integer(t token) (int, bool) {
	if t.kind != tNumber || strings.Contains(t.text, ".") || len(t.text) > 9 {
		return 0, false
	}
	v, err := strconv.Atoi(t.text)
	return v, err == nil
}

// typeName parses one type declaration: words, an optional argument list
// and optional trailing words, as in
//
//	NUMERIC(10, 2)
//	TIMESTAMP(3) WITH TIME ZONE
//	NVARCHAR(MAX)
//
// The words, joined by single spaces and upper-cased, must name an entry
// in the target's allowlist (its CAST allowlist when cast is true), and
// the arguments must satisfy that entry.
func (p *parser) typeName(cast bool) *Refusal {
	start := p.peek().off
	var before, after []string
	for p.peek().kind == tWord && !p.isWord("AS") {
		before = append(before, strings.ToUpper(p.next().text))
		if len(before) > 4 {
			return refuse(CodeType, start)
		}
	}
	if len(before) == 0 {
		return refuse(CodeType, start)
	}
	var args []token
	if p.isOp("(") {
		p.next()
		for {
			t := p.peek()
			if t.kind != tNumber && t.kind != tWord {
				return refuse(CodeType, t.off)
			}
			args = append(args, p.next())
			if len(args) > 2 {
				return refuse(CodeType, start)
			}
			if !p.isOp(",") {
				break
			}
			p.next()
		}
		if err := p.expectOp(")"); err != nil {
			return refuse(CodeType, start)
		}
		for p.peek().kind == tWord {
			after = append(after, strings.ToUpper(p.next().text))
			if len(after) > 3 {
				return refuse(CodeType, start)
			}
		}
	}
	key := strings.Join(append(append([]string{}, before...), after...), " ")
	table := p.d.types
	if cast && p.d.castTypes != nil {
		table = p.d.castTypes
	}
	spec, ok := table[key]
	if !ok {
		return refuse(CodeType, start)
	}
	if !spec.accepts(len(before), args) {
		return refuse(CodeType, start)
	}
	return nil
}

// accepts reports whether args are valid for the type: their count, their
// position (after argPos words) and each value's range. MAX is accepted
// only as the sole argument of types that allow it.
func (s typeSpec) accepts(wordsBefore int, args []token) bool {
	if len(args) == 0 {
		return s.minArgs == 0
	}
	if len(args) < s.minArgs || len(args) > s.maxArgs || wordsBefore != s.argPos {
		return false
	}
	if len(args) == 1 && args[0].kind == tWord {
		return s.allowMax && strings.EqualFold(args[0].text, "MAX")
	}
	first, ok := integer(args[0])
	if !ok || first < s.firstMin || first > s.firstMax {
		return false
	}
	if len(args) == 2 {
		second, ok := integer(args[1])
		if !ok || second < 0 || second > first || second > s.secondMax {
			return false
		}
	}
	return true
}
