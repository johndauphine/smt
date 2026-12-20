package expr

import (
	"fmt"
	"strings"
)

// Generated is the closed arithmetic subset used for scratch generated
// columns. Its nodes are private. Parsing fixes all names to independent
// columns of the same table, and excludes function calls and subqueries.
type Generated struct {
	guard, value                       Node
	casts, projected, unsafeProjection bool
	textDialect, left, right           string
}

type generatedNumeric struct{ Node }

// ParseGenerated accepts exact arithmetic, optionally guarded by CASE WHEN
// <predicate> THEN NULL ELSE <arithmetic> END. Keep this narrower than
// ParseCheck: a generated column is evaluated on every write.
// The callback verifies the operand and identifies exact decimal columns.
func ParseGenerated(raw, dialect string, numeric func(string) (valid, decimal bool)) (*Generated, error) {
	refused := fmt.Errorf("unsupported generated expression")
	if len(raw) > 4096 {
		return nil, refused
	}
	toks, ok := tokenize(raw)
	if !ok || len(toks) == 0 || len(toks) > 256 {
		return nil, refused
	}
	// The general default parser discards some lexical casts. Keep only
	// explicit PostgreSQL numeric coercions in this grammar. Precision,
	// scale and array modifiers are left unconsumed and therefore refused.
	for _, t := range toks {
		if t.kind == tkIdent && (strings.EqualFold(t.val, "cast") || strings.EqualFold(t.val, "convert")) ||
			t.kind == tkOp && t.val == "::" && dialect != Postgres {
			return nil, refused
		}
	}
	p := &parser{toks: toks, generated: true}
	var g Generated
	groups := 0
	for p.punct("(") {
		groups++
	}
	if p.keyword("CASE", "WHEN") {
		g.guard = p.parseOr()
		if g.guard == nil || !p.keyword("THEN", "NULL") {
			return nil, refused
		}
		if p.op("::") && !p.keyword("numeric") {
			return nil, refused
		}
		if !p.keyword("ELSE") {
			return nil, refused
		}
		g.value = p.parseOr()
		if !p.keyword("END") {
			return nil, refused
		}
		for range groups {
			if !p.punct(")") {
				return nil, refused
			}
		}
	} else {
		p.pos = 0
		g.value = p.parseOr()
	}
	if !p.atEnd() {
		return nil, refused
	}
	refs := 0
	decimal := map[string]bool{}
	var valid func(Node, bool) bool
	valid = func(node Node, boolean bool) bool {
		switch v := node.(type) {
		case Paren:
			return valid(v.X, boolean)
		case Ident:
			refs++
			ok, exactDecimal := numeric(v.Name)
			decimal[v.Name] = exactDecimal
			return !boolean && ok
		case generatedNumeric:
			g.casts = true
			return !boolean && valid(v.Node, false)
		case Lit:
			return !boolean && v.Kind == LitNumber && len(v.Num) <= 38
		case Unary:
			return (boolean && (v.Op == "IS NULL" || v.Op == "IS NOT NULL") || !boolean && v.Op == "-") && valid(v.X, false)
		case Binary:
			switch v.Op {
			case "AND", "OR":
				return boolean && valid(v.L, true) && valid(v.R, true)
			case "=", "<>", "<", "<=", ">", ">=":
				return boolean && valid(v.L, false) && valid(v.R, false)
			case "+", "-", "*", "/":
				return !boolean && valid(v.L, false) && valid(v.R, false)
			}
		}
		return false
	}
	if !valid(g.value, false) || refs == 0 || g.guard != nil && !valid(g.guard, true) {
		return nil, refused
	}
	g.unsafeProjection = !safeDecimalProjection(g.guard, decimal) || !safeDecimalProjection(g.value, decimal)
	return &g, nil
}

// Check every operation before stripping a PostgreSQL numeric annotation.
// A decimal elsewhere in the tree, including an outer result conversion,
// cannot prevent an inner integer division or integer overflow.
func safeDecimalProjection(n Node, decimal map[string]bool) bool {
	// An uncast decimal operand must survive in the same binary operation
	// as each removed integer-literal cast. Keep column and compound casts
	// native only. A bare integer division differs across engines too.
	var visit func(Node) (isDecimal, needsDecimal, ok bool)
	visit = func(n Node) (bool, bool, bool) {
		switch x := n.(type) {
		case Paren:
			return visit(x.X)
		case Ident:
			return decimal[x.Name], false, true
		case Lit:
			return strings.Contains(x.Num, "."), false, true
		case generatedNumeric:
			operand := x.Node
			for {
				p, ok := operand.(Paren)
				if !ok {
					break
				}
				operand = p.X
			}
			lit, ok := operand.(Lit)
			hasPoint := strings.Contains(lit.Num, ".")
			return hasPoint, !hasPoint, ok
		case Unary:
			d, needs, ok := visit(x.X)
			return d, false, ok && !needs
		case Binary:
			left, needLeft, okLeft := visit(x.L)
			right, needRight, okRight := visit(x.R)
			d := left || right
			return d, false, okLeft && okRight && (d || !needLeft && !needRight && x.Op != "/")
		}
		return false, false, n == nil
	}
	_, needs, ok := visit(n)
	return ok && !needs
}

// ProjectGenerated allows equivalent text concatenation and the numeric
// literals PostgreSQL annotates in a decimal computation. Never discard
// an explicit conversion of a column or expression.
func (g Generated) ProjectGenerated(target string) (*Generated, error) {
	if g.textDialect != "" {
		g.textDialect = target
	}
	if g.unsafeProjection {
		return nil, ErrUnsupported
	}
	if target != Postgres {
		g.casts = false
	}
	g.projected = true
	return &g, nil
}

// SQL emits fully parenthesized operations. Grouping, order, guards and
// column bindings survive read-back even if a server drops parentheses.
func (g *Generated) SQL(quote func(string) string) string {
	if g.textDialect != "" {
		return g.textSQL(g.textDialect, quote)
	}
	var render func(Node) string
	render = func(node Node) string {
		switch v := node.(type) {
		case Paren:
			return render(v.X)
		case Ident:
			return quote(v.Name)
		case generatedNumeric:
			if !g.casts {
				return render(v.Node)
			}
			return "(" + render(v.Node) + ")::numeric"
		case Lit:
			return v.Num
		case Unary:
			if v.Op == "-" {
				return "(-" + render(v.X) + ")"
			}
			return "(" + render(v.X) + " " + v.Op + ")"
		case Binary:
			return "(" + render(v.L) + " " + v.Op + " " + render(v.R) + ")"
		}
		return ""
	}
	if g.guard != nil {
		return "CASE WHEN " + render(g.guard) + " THEN NULL ELSE " + render(g.value) + " END"
	}
	return render(g.value)
}

// Definition is shared by the source reconstruction and target renderers.
// name, typ and quote come from the renderer for the selected engine.
func (g *Generated) Definition(engine, name, typ string, stored, nullable bool, quote func(string) string) (string, error) {
	if g == nil || g.value == nil && g.textDialect == "" {
		return "", fmt.Errorf("missing generated expression")
	}
	if g.casts && engine != Postgres {
		return "", fmt.Errorf("generated numeric casts require a PostgreSQL target")
	}
	value := g.SQL(quote)
	if g.textDialect != "" {
		if engine == MSSQL && !g.projected {
			return "", fmt.Errorf("generated concatenation has no verified SQL Server projection")
		}
		value = g.textSQL(engine, quote)
	}
	var definition string
	switch engine {
	case MSSQL:
		if g.projected && g.textDialect == "" {
			// SQL Server infers the result precision from the operands. Preserve
			// the source result declaration with a conversion to the rendered type.
			if !strings.HasPrefix(typ, "DECIMAL(") {
				return "", ErrUnsupported
			}
			value = "CONVERT(" + typ + ", " + value + ")"
		}
		definition = name + " AS (" + value + ")"
		if stored {
			definition += " PERSISTED"
		} else if !nullable {
			return "", fmt.Errorf("non-null SQL Server computed columns must be persisted")
		}
	case MySQL, Postgres:
		definition = name + " " + typ + " GENERATED ALWAYS AS (" + value + ")"
		if stored {
			definition += " STORED"
		} else if engine == MySQL {
			definition += " VIRTUAL"
		} else {
			return "", fmt.Errorf("virtual generated columns are outside PostgreSQL scratch scope")
		}
	default:
		return "", fmt.Errorf("unsupported generated column target")
	}
	if !nullable {
		definition += " NOT NULL"
	}
	return definition, nil
}
