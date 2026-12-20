package migration

// Native text CHECKs are parsed before rendering. The catalog retains the
// original metadata for evidence. No model-supplied regular expression or
// SQL fragment is evaluated by this adapter.

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/johndauphine/smt/internal/expr"
)

const (
	emailRegex = `^[^@\s]+@[^@\s]+\.[^@\s]+$`
	// The POSIX space class and literal-dot bracket keep the same semantics
	// without requiring backslashes in an executable program.
	emailPOSIX = `^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$`
	colorRegex = `^#[0-9A-Fa-f]{6}$`
	colorLike  = `#[0-9A-Fa-f][0-9A-Fa-f][0-9A-Fa-f][0-9A-Fa-f][0-9A-Fa-f][0-9A-Fa-f]`
)

// MySQL's catalog escapes the delimiters around introduced literals.
// Decode only the ASCII labels and fixed pattern that the IR can prove.
// The expression still has to parse closed and bind to the source table.
var mysqlCheckLiteral = regexp.MustCompile(`_(?:latin1|utf8mb3|utf8mb4)\\'([a-z][a-z0-9_]{0,62}|\^#\[0-9A-Fa-f\]\{6\}\$|` + regexp.QuoteMeta(emailPOSIX) + `|` + regexp.QuoteMeta("^"+colorLike+"$") + `)\\'`)

func nativeCheckBody(engine, raw string) string {
	body := strings.TrimSpace(raw)
	if len(body) > 5 && strings.EqualFold(body[:5], "CHECK") && strings.HasPrefix(strings.TrimSpace(body[5:]), "(") {
		body = strings.TrimSpace(body[5:])
	}
	switch engine {
	case "postgres":
		// Only the complete anchored pattern has this portable spelling.
		if strings.Contains(body, emailRegex) {
			n := unwrapParen(expr.ParseCheck(body, engine))
			if like, ok := n.(expr.Like); ok && patternKind(engine, like) == "email" {
				body = strings.Replace(body, "'"+emailRegex+"'", "'"+emailPOSIX+"'", 1)
			}
		}
	case "mysql":
		body = mysqlCheckLiteral.ReplaceAllString(body, "'$1'")
	}
	return body
}

func patternKind(engine string, like expr.Like) string {
	lit, ok := unwrapParen(like.Pattern).(expr.Lit)
	if !ok || lit.Kind != expr.LitString || lit.Bare || like.Not {
		return ""
	}
	switch {
	case like.Regex && (engine == "postgres" && lit.Str == emailRegex || lit.Str == emailPOSIX):
		return "email"
	case (engine == "mysql" || engine == "postgres") && like.Regex && (lit.Str == colorRegex || lit.Str == "^"+colorLike+"$"),
		engine == "mssql" && !like.Regex && lit.Str == colorLike:
		return "color"
	}
	return ""
}

func patternCanonical(like expr.Like, resolve func(string) (checkColumn, bool)) (string, bool) {
	col, ok := checkIdent(like.X, resolve)
	kind := col.pattern
	if !ok || kind == "" {
		return "", false
	}
	return kind + "(c:" + strconv.Quote(col.name) + ")", true
}

// textCheck recognises only a direct self comparison, an anchored email
// check, or a six-digit colour check with an optional same-column NULL arm.
// More complex expressions still go through the original predicate gate.
func textCheck(engine string, n expr.Node) (name, kind string) {
	n = unwrapParen(n)
	identifier := func(x expr.Node) string {
		id, _ := unwrapParen(x).(expr.Ident)
		return id.Name
	}
	switch x := n.(type) {
	case expr.Binary:
		if x.Op == "OR" {
			guard, ok := unwrapParen(x.L).(expr.Unary)
			rhs, like := unwrapParen(x.R).(expr.Like)
			if ok && guard.Op == "IS NULL" && like && identifier(guard.X) == identifier(rhs.X) && patternKind(engine, rhs) == "color" {
				return identifier(rhs.X), "color"
			}
		}
		if x.Op == "=" {
			call, ok := unwrapParen(x.R).(expr.Call)
			if ok && call.Fn == expr.PassThroughFn && len(call.Args) == 1 && identifier(x.L) == identifier(call.Args[0]) {
				fn := strings.ToLower(call.Raw)
				if fn == "upper" || fn == "lower" {
					return identifier(x.L), fn
				}
			}
		}
	case expr.Like:
		return identifier(x.X), patternKind(engine, x)
	}
	return "", ""
}

func nativeTextCheck(engine, definition string) (string, string) {
	return textCheck(engine, expr.ParseCheck(nativeCheckBody(engine, definition), engine))
}

func columnCheck(engine string, table Table, name string) string {
	for _, obj := range table.Objects {
		if obj.Kind != CheckObject {
			continue
		}
		col, kind := nativeTextCheck(engine, obj.Definition)
		if col == name && kind != "" {
			return kind
		}
	}
	return ""
}

func checkedDomain(engine string, table Table, col ColumnFact) (typedShape, bool) {
	s, ok := columnTypedShape(engine, col)
	if ok && s.kind == Text && (s.neutral || s.special == "char") {
		s.check = columnCheck(engine, table, col.Name)
	}
	return s, ok
}

// Only constrained fields may use punctuation and mixed case in tests.
// Include non-matching spellings so the database can reject invalid rows.
func (s typedShape) acceptsCheckedText(text string) bool {
	if s.length > 0 && int64(len(text)) > s.length || s.special == "char" && int64(len(text)) != s.length {
		return false
	}
	for i := range len(text) {
		ch := text[i]
		if ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ddlDigit(ch) {
			continue
		}
		switch s.check {
		case "email":
			if strings.ContainsRune("@._+- \t", rune(ch)) {
				continue
			}
		case "color":
			if ch == '#' {
				continue
			}
		case "upper", "lower":
			if ch == '-' || ch == '_' {
				continue
			}
		}
		return false
	}
	return true
}
