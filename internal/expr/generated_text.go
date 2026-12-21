package expr

// Generated text uses a single space between two known non-null columns.
// MySQL and PostgreSQL spell concatenation differently and PostgreSQL's
// CONCAT function is not immutable. Keep the native operator in each case.

import "strings"

// ParseGeneratedText accepts exactly two text columns with a literal ASCII
// space between them. Every other separator, function and cast is refused.
func ParseGeneratedText(raw, dialect string, input func(string) bool) (*Generated, error) {
	if len(raw) > 4096 {
		return nil, ErrUnsupported
	}
	if dialect == MySQL {
		// INFORMATION_SCHEMA on MySQL 8 can escape the quotes it emits
		// around the introduced literal. Match only the constant space.
		for _, charset := range []string{"_latin1", "_utf8mb4", "_utf8mb3"} {
			raw = strings.ReplaceAll(raw, charset+`\' \'`, "' '")
		}
	}
	tokens, ok := tokenize(raw)
	if !ok || len(tokens) > 48 {
		return nil, ErrUnsupported
	}
	p := parser{toks: tokens}
	name := func() string {
		group := dialect == Postgres && p.punct("(")
		tok, ok := p.next()
		if group && (!p.punct(")") || !p.op("::") || !p.keyword("text")) {
			return ""
		}
		if !ok || (tok.kind != tkIdent && tok.kind != tkQIdent) || !input(tok.val) {
			return ""
		}
		return tok.val
	}
	space := func() bool {
		tok, ok := p.next()
		return ok && tok == (token{tkString, " "})
	}
	var a, b string
	switch dialect {
	case MySQL, MSSQL:
		outer := dialect == MSSQL && p.punct("(")
		if !p.keyword("concat") || !p.punct("(") {
			return nil, ErrUnsupported
		}
		a = name()
		if !p.punct(",") || !space() || !p.punct(",") {
			return nil, ErrUnsupported
		}
		b = name()
		if !p.punct(")") || outer && !p.punct(")") {
			return nil, ErrUnsupported
		}
	case Postgres:
		// The deparser groups the first pair separately from the whole.
		outer := p.punct("(")
		inner := p.punct("(")
		a = name()
		if !p.op("||") || !space() || p.op("::") && !p.keyword("text") {
			return nil, ErrUnsupported
		}
		if inner && !p.punct(")") {
			return nil, ErrUnsupported
		}
		if !p.op("||") {
			return nil, ErrUnsupported
		}
		b = name()
		if outer && !p.punct(")") {
			return nil, ErrUnsupported
		}
	default:
		return nil, ErrUnsupported
	}
	if !p.atEnd() || a == "" || b == "" {
		return nil, ErrUnsupported
	}
	return &Generated{textDialect: dialect, left: a, right: b}, nil
}

func (g *Generated) textSQL(engine string, quote func(string) string) string {
	a, b := quote(g.left), quote(g.right)
	if engine == Postgres {
		return "((" + a + " || ' '::text) || " + b + ")"
	}
	return "CONCAT(" + a + ", ' ', " + b + ")"
}
