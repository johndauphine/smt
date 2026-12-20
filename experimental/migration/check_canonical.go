package migration

import (
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/johndauphine/smt/internal/expr"
)

// IR CHECK fallback: scope and comparison form.
//
// Checks outside the numeric term grammar (parseCatalogCheck) reach the
// model description, the source scratch copy and read-back through the
// expression IR. The fallback is deliberately narrow, because its output
// is executed and compared:
//
//   - every referenced column has the Text or Boolean typed shape or is an
//     exact numeric (numericType: integers, decimal, numeric), and each
//     literal matches its column's class (strings for
//     Text, booleans or 0/1 for Boolean, numbers for numeric columns);
//   - a Date, Time or timestamp column appears only in IS [NOT] NULL or
//     compared with another column of the same kind;
//   - the predicate uses only column references, literals, comparisons
//     (ordering only on numeric and like-kind temporal columns), numeric
//     +, - and * over numeric columns, UPPER and LOWER of text,
//     the fixed native patterns in text_check.go, IN lists,
//     AND, OR, NOT and IS [NOT] NULL;
//   - a PostgreSQL definition carries only lossless casts without a
//     length: text, character varying or varchar (or their arrays) when
//     every referenced column is Text, numeric when every one is numeric,
//     and none over a Boolean column. Quoted type names refuse.
//
// Engines store the same predicate in different text: PostgreSQL writes an
// IN list as "= ANY (ARRAY[...])", SQL Server as an OR chain of equalities,
// and booleans as true/false or 1/0. Read-back therefore compares the
// canonical form below, never rendered text.

// pgCast finds each admitted PostgreSQL cast, spelled exactly as the
// catalog stores it (case-sensitive, unquoted), and the byte after it.
var pgCast = regexp.MustCompile(`::(text|character varying|varchar|numeric)(\[\])?([^A-Za-z0-9_"(]|$)`)

// checkClasses records which column classes a predicate references.
type checkClasses struct{ text, boolean, numeric, temporal bool }

// checkCastsAllowed reports whether every cast in a PostgreSQL definition
// is lossless for the classes referenced. Other engines store no casts in
// checks. A cast the pattern does not match, such as one with a length
// (character varying(5) truncates) or a quoted type, refuses because the
// match count falls short of the "::" count.
func checkCastsAllowed(engine, definition string, classes checkClasses) bool {
	if engine != "postgres" || !strings.Contains(definition, "::") {
		return true
	}
	if classes.boolean || classes.temporal {
		return false
	}
	matches := pgCast.FindAllStringSubmatch(definition, -1)
	if len(matches) != strings.Count(definition, "::") {
		return false
	}
	for _, m := range matches {
		if m[1] == "numeric" {
			if classes.text || !classes.numeric {
				return false
			}
		} else if classes.numeric || !classes.text {
			return false
		}
	}
	return true
}

// checkColumn is a referenced column as the canonical form sees it.
type checkColumn struct {
	name    string // projected or bound name
	pattern string // closed, engine-specific pattern on this column only
	boolean bool
	numeric bool // exact numeric; otherwise Text unless boolean or temporal
	// temporal is a date/time typed kind. Such a column is compared only
	// with another column of the same kind, never with a literal, so no
	// literal format or time zone enters the comparison.
	temporal ValueKind
}

// canonicalCheck serialises a closed predicate in a form that is equal for
// equivalent stored text across the three engines. resolve maps a source
// identifier to its column, refusing columns outside the fallback scope.
func canonicalCheck(n expr.Node, resolve func(string) (checkColumn, bool)) (string, bool) {
	switch v := n.(type) {
	case expr.Paren:
		return canonicalCheck(v.X, resolve)
	case expr.Like:
		return patternCanonical(v, resolve)
	case expr.Ident:
		col, ok := resolve(v.Name)
		return "c:" + strconv.Quote(col.name), ok
	case expr.Lit:
		// A bare literal predicate is outside the scope.
		return "", false
	case expr.Unary:
		switch v.Op {
		case "NOT", "IS NULL", "IS NOT NULL":
			x, ok := canonicalCheck(v.X, resolve)
			return strings.ToLower(v.Op) + "(" + x + ")", ok
		}
		return "", false
	case expr.In:
		col, ok := checkIdent(v.X, resolve)
		if !ok {
			return "", false
		}
		values, ok := canonicalValues(v.List, col)
		if !ok {
			return "", false
		}
		set := "in(c:" + strconv.Quote(col.name) + ";" + strings.Join(values, ",") + ")"
		if v.Not {
			return "not(" + set + ")", true
		}
		return set, true
	case expr.Binary:
		switch v.Op {
		case "AND", "OR":
			return canonicalJunction(v, resolve)
		case "=", "<>", "!=", "<", ">", "<=", ">=":
			return canonicalComparison(v, resolve)
		}
	}
	return "", false
}

// checkIdent resolves a (parenthesised) column reference.
func checkIdent(n expr.Node, resolve func(string) (checkColumn, bool)) (checkColumn, bool) {
	for {
		p, ok := n.(expr.Paren)
		if !ok {
			break
		}
		n = p.X
	}
	id, ok := n.(expr.Ident)
	if !ok {
		return checkColumn{}, false
	}
	return resolve(id.Name)
}

// canonicalLiteral writes one literal compared with col, refusing a
// literal of another class. On a Boolean column 1 and 0 are the booleans
// SQL Server and MySQL store for true and false; numbers are normalised
// so 0, 0.00 and +0 agree.
func canonicalLiteral(l expr.Lit, col checkColumn) (string, bool) {
	switch {
	case l.Kind == expr.LitNull:
		return "null", true
	case col.boolean && l.Kind == expr.LitBool:
		return "b:" + strconv.FormatBool(l.Bool), true
	case col.boolean && l.Kind == expr.LitNumber && (l.Num == "1" || l.Num == "0"):
		return "b:" + strconv.FormatBool(l.Num == "1"), true
	case col.temporal != "":
		return "", false
	case col.numeric && l.Kind == expr.LitNumber:
		number, ok := checkNumber(l.Num)
		return "n:" + number, ok
	case !col.boolean && !col.numeric && l.Kind == expr.LitString:
		return "s:" + strconv.Quote(l.Str), true
	}
	return "", false
}

// checkNumber normalises a plain decimal literal; exponents refuse.
func checkNumber(text string) (string, bool) {
	text = strings.TrimPrefix(text, "+")
	negative := strings.HasPrefix(text, "-")
	text = strings.TrimPrefix(text, "-")
	whole, fraction, _ := strings.Cut(text, ".")
	if whole == "" && fraction == "" {
		return "", false
	}
	for _, r := range whole + fraction {
		if r < '0' || r > '9' {
			return "", false
		}
	}
	whole = strings.TrimLeft(whole, "0")
	fraction = strings.TrimRight(fraction, "0")
	if whole == "" {
		whole = "0"
	}
	if fraction != "" {
		whole += "." + fraction
	}
	if negative && whole != "0" {
		whole = "-" + whole
	}
	return whole, true
}

// canonicalValues writes an IN list as a sorted, de-duplicated set.
func canonicalValues(list []expr.Node, col checkColumn) ([]string, bool) {
	var values []string
	for _, item := range list {
		for {
			p, ok := item.(expr.Paren)
			if !ok {
				break
			}
			item = p.X
		}
		l, ok := item.(expr.Lit)
		if !ok {
			return nil, false
		}
		text, ok := canonicalLiteral(l, col)
		if !ok {
			return nil, false
		}
		values = append(values, text)
	}
	slices.Sort(values)
	return slices.Compact(values), len(values) > 0
}

// canonicalComparison writes a comparison with a column-derived operand
// first. A bare column equal to a literal is written as a one-value set,
// so an OR chain of equalities merges into the same set as an IN list.
func canonicalComparison(b expr.Binary, resolve func(string) (checkColumn, bool)) (string, bool) {
	op := b.Op
	if op == "!=" {
		op = "<>"
	}
	l, r := b.L, b.R
	left, class, ok := canonicalOperand(l, resolve)
	if !ok {
		flip := map[string]string{"=": "=", "<>": "<>", "<": ">", ">": "<", "<=": ">=", ">=": "<="}
		l, r, op = r, l, flip[op]
		if left, class, ok = canonicalOperand(l, resolve); !ok {
			return "", false
		}
	}
	// Ordering compares only numbers and like-kind temporals: collations
	// order text differently.
	if op != "=" && op != "<>" && !class.numeric && class.temporal == "" {
		return "", false
	}
	right, other, isOperand := canonicalOperand(r, resolve)
	if isOperand {
		if other.numeric != class.numeric || other.boolean != class.boolean || other.temporal != class.temporal {
			return "", false
		}
		return "cmp(" + left + op + right + ")", true
	}
	for {
		p, isParen := r.(expr.Paren)
		if !isParen {
			break
		}
		r = p.X
	}
	lit, isLit := r.(expr.Lit)
	if !isLit {
		return "", false
	}
	value, ok := canonicalLiteral(lit, class)
	if !ok {
		return "", false
	}
	if _, bare := checkIdent(l, resolve); bare && op == "=" {
		return "in(" + left + ";" + value + ")", true
	}
	return "cmp(" + left + op + value + ")", true
}

// canonicalOperand writes a column-derived operand and its class: a
// column, numeric arithmetic (+, -, *; division differs between engines)
// over numeric columns and literals, or UPPER/LOWER of a text operand.
func canonicalOperand(n expr.Node, resolve func(string) (checkColumn, bool)) (string, checkColumn, bool) {
	switch v := n.(type) {
	case expr.Paren:
		return canonicalOperand(v.X, resolve)
	case expr.Ident:
		col, ok := resolve(v.Name)
		return "c:" + strconv.Quote(col.name), col, ok
	case expr.Binary:
		if v.Op != "+" && v.Op != "-" && v.Op != "*" {
			return "", checkColumn{}, false
		}
		numeric := checkColumn{numeric: true}
		side := func(n expr.Node) (string, bool) {
			if text, class, ok := canonicalOperand(n, resolve); ok {
				return text, class.numeric
			}
			for {
				p, isParen := n.(expr.Paren)
				if !isParen {
					break
				}
				n = p.X
			}
			if lit, isLit := n.(expr.Lit); isLit && lit.Kind == expr.LitNumber {
				return canonicalLiteral(lit, numeric)
			}
			return "", false
		}
		l, okL := side(v.L)
		r, okR := side(v.R)
		// At least one side is a column, so the operand is column-derived.
		_, _, colL := canonicalOperand(v.L, resolve)
		_, _, colR := canonicalOperand(v.R, resolve)
		return v.Op + "(" + l + " " + r + ")", numeric, okL && okR && (colL || colR)
	case expr.Call:
		name := strings.ToLower(v.Raw)
		if v.Fn != expr.PassThroughFn || (name != "upper" && name != "lower") || len(v.Args) != 1 {
			return "", checkColumn{}, false
		}
		arg, class, ok := canonicalOperand(v.Args[0], resolve)
		if !ok || class.numeric || class.boolean || class.temporal != "" {
			return "", checkColumn{}, false
		}
		return name + "(" + arg + ")", checkColumn{}, true
	}
	return "", checkColumn{}, false
}

// valueSet reports a column's allowed values when an operand is an IN
// list or a column-to-literal equality, read from the nodes so a literal
// holding a comma or semicolon cannot split.
func valueSet(n expr.Node, resolve func(string) (checkColumn, bool)) (string, []string, bool) {
	for {
		p, ok := n.(expr.Paren)
		if !ok {
			break
		}
		n = p.X
	}
	switch v := n.(type) {
	case expr.In:
		if v.Not {
			return "", nil, false
		}
		col, ok := checkIdent(v.X, resolve)
		if !ok {
			return "", nil, false
		}
		values, ok := canonicalValues(v.List, col)
		return "c:" + strconv.Quote(col.name), values, ok
	case expr.Binary:
		if v.Op != "=" {
			return "", nil, false
		}
		l, r := v.L, v.R
		if _, ok := checkIdent(l, resolve); !ok {
			l, r = r, l
		}
		col, ok := checkIdent(l, resolve)
		if !ok {
			return "", nil, false
		}
		values, ok := canonicalValues([]expr.Node{r}, col)
		return "c:" + strconv.Quote(col.name), values, ok
	}
	return "", nil, false
}

// canonicalJunction flattens AND/OR, merges one-column value sets under
// OR, and sorts the operands.
func canonicalJunction(b expr.Binary, resolve func(string) (checkColumn, bool)) (string, bool) {
	var operands []expr.Node
	var flatten func(expr.Node)
	flatten = func(n expr.Node) {
		for {
			p, ok := n.(expr.Paren)
			if !ok {
				break
			}
			n = p.X
		}
		if inner, ok := n.(expr.Binary); ok && inner.Op == b.Op {
			flatten(inner.L)
			flatten(inner.R)
			return
		}
		operands = append(operands, n)
	}
	flatten(b)
	sets := map[string][]string{}
	var terms []string
	for _, operand := range operands {
		if b.Op == "OR" {
			if column, values, ok := valueSet(operand, resolve); ok {
				sets[column] = append(sets[column], values...)
				continue
			}
		}
		text, ok := canonicalCheck(operand, resolve)
		if !ok {
			return "", false
		}
		terms = append(terms, text)
	}
	for column, values := range sets {
		slices.Sort(values)
		terms = append(terms, "in("+column+";"+strings.Join(slices.Compact(values), ",")+")")
	}
	if len(terms) == 1 {
		return terms[0], true
	}
	slices.Sort(terms)
	return strings.ToLower(b.Op) + "(" + strings.Join(terms, " ") + ")", true
}

// termCanonical writes one numeric-grammar term (column op number) in
// the canonical form canonicalComparison gives the same comparison.
func termCanonical(column string, term checkTerm) string {
	op := term.op
	if op == "!=" {
		op = "<>"
	}
	number, ok := checkNumber(term.number)
	if !ok {
		number = term.number
	}
	if op == "=" {
		return "in(c:" + strconv.Quote(column) + ";n:" + number + ")"
	}
	return "cmp(c:" + strconv.Quote(column) + op + "n:" + number + ")"
}

// joinCanonical joins operands the way canonicalJunction does: one
// operand stands alone, more are sorted under the operator.
func joinCanonical(op string, parts []string) string {
	if len(parts) == 1 {
		return parts[0]
	}
	sorted := slices.Clone(parts)
	slices.Sort(sorted)
	return op + "(" + strings.Join(sorted, " ") + ")"
}
