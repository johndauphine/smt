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
//   - every referenced column has the Text or Boolean typed shape;
//   - the predicate uses only column references, string/number/boolean/
//     NULL literals, comparisons, IN lists, AND, OR, NOT and IS [NOT] NULL;
//   - a PostgreSQL definition carries no cast except a lossless text-family
//     cast (text, character varying, bpchar, or their arrays) without a
//     length, and none at all over a Boolean column.
//
// Engines store the same predicate in different text: PostgreSQL writes an
// IN list as "= ANY (ARRAY[...])", SQL Server as an OR chain of equalities,
// and booleans as true/false or 1/0. Read-back therefore compares the
// canonical form below, never rendered text.

// pgCast finds each PostgreSQL cast and what follows its type name.
var pgCast = regexp.MustCompile(`::\s*("?[a-z_]+(?: [a-z_]+)*"?)\s*(\[\])?\s*(\(?)`)

// losslessTextCasts are the casts a text column or literal may carry.
var losslessTextCasts = map[string]bool{"text": true, "character varying": true, "varchar": true, "bpchar": true}

// checkCastsAllowed reports whether every cast in a PostgreSQL definition
// is a lossless text-family cast. Other engines store no casts in checks.
func checkCastsAllowed(engine, definition string, boolean bool) bool {
	if engine != "postgres" || !strings.Contains(definition, "::") {
		return true
	}
	if boolean {
		return false
	}
	matches := pgCast.FindAllStringSubmatch(strings.ToLower(definition), -1)
	if len(matches) != strings.Count(definition, "::") {
		return false
	}
	for _, m := range matches {
		// A length, as in character varying(5), truncates: refuse it.
		if !losslessTextCasts[strings.Trim(m[1], `"`)] || m[3] == "(" {
			return false
		}
	}
	return true
}

// checkColumn is a referenced column as the canonical form sees it.
type checkColumn struct {
	name    string // projected or bound name
	boolean bool
}

// canonicalCheck serialises a closed predicate in a form that is equal for
// equivalent stored text across the three engines. resolve maps a source
// identifier to its column, refusing columns outside the fallback scope.
func canonicalCheck(n expr.Node, resolve func(string) (checkColumn, bool)) (string, bool) {
	switch v := n.(type) {
	case expr.Paren:
		return canonicalCheck(v.X, resolve)
	case expr.Ident:
		col, ok := resolve(v.Name)
		return "c:" + strconv.Quote(col.name), ok
	case expr.Lit:
		return canonicalLiteral(v, false)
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
		values, ok := canonicalValues(v.List, col.boolean)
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

// canonicalLiteral writes one literal; on a Boolean column 1 and 0 are the
// booleans SQL Server and MySQL store for true and false.
func canonicalLiteral(l expr.Lit, boolean bool) (string, bool) {
	switch l.Kind {
	case expr.LitString:
		return "s:" + strconv.Quote(l.Str), true
	case expr.LitBool:
		return "b:" + strconv.FormatBool(l.Bool), true
	case expr.LitNull:
		return "null", true
	case expr.LitNumber:
		if boolean && (l.Num == "1" || l.Num == "0") {
			return "b:" + strconv.FormatBool(l.Num == "1"), true
		}
		return "n:" + l.Num, true
	}
	return "", false
}

// canonicalValues writes an IN list as a sorted, de-duplicated set.
func canonicalValues(list []expr.Node, boolean bool) ([]string, bool) {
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
		text, ok := canonicalLiteral(l, boolean)
		if !ok {
			return nil, false
		}
		values = append(values, text)
	}
	slices.Sort(values)
	return slices.Compact(values), len(values) > 0
}

// canonicalComparison writes column-against-literal with the column first.
func canonicalComparison(b expr.Binary, resolve func(string) (checkColumn, bool)) (string, bool) {
	op := b.Op
	if op == "!=" {
		op = "<>"
	}
	l, r := b.L, b.R
	if _, ok := checkIdent(l, resolve); !ok {
		flip := map[string]string{"=": "=", "<>": "<>", "<": ">", ">": "<", "<=": ">=", ">=": "<="}
		l, r, op = r, l, flip[op]
	}
	col, ok := checkIdent(l, resolve)
	if !ok {
		return "", false
	}
	for {
		p, isParen := r.(expr.Paren)
		if !isParen {
			break
		}
		r = p.X
	}
	if id, isIdent := r.(expr.Ident); isIdent {
		other, ok := resolve(id.Name)
		return "cmp(c:" + strconv.Quote(col.name) + op + "c:" + strconv.Quote(other.name) + ")", ok
	}
	lit, isLit := r.(expr.Lit)
	if !isLit {
		return "", false
	}
	value, ok := canonicalLiteral(lit, col.boolean)
	if !ok {
		return "", false
	}
	if op == "=" {
		// An equality is a one-value IN, so an OR chain of equalities on
		// one column merges into the same set as an IN list.
		return "in(c:" + strconv.Quote(col.name) + ";" + value + ")", true
	}
	return "cmp(c:" + strconv.Quote(col.name) + op + value + ")", true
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
		values, ok := canonicalValues(v.List, col.boolean)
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
		values, ok := canonicalValues([]expr.Node{r}, col.boolean)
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
