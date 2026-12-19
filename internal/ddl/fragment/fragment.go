// Package fragment is the positive grammar for model-authored SQL fragments
// in hybrid AI migration (phase 3 of docs/hybrid-ai-migration-plan.md).
//
// A fragment fills one gap that SMT's deterministic renderer left open (see
// internal/ddl/gaps). SMT places an accepted fragment verbatim inside its
// own fixed wrapper, such as DEFAULT (...) or CHECK (...), so this package is
// a security boundary: a fragment is accepted only when every byte belongs
// to exactly one allowed production for its gap kind and target.
//
// This package owns that decision and nothing else. It must never rewrite,
// normalise or echo a fragment, consult a database, or accept text it cannot
// fully classify. It checks containment and shape, not meaning: an accepted
// fragment can still compute the wrong value, which is the behavioural
// suite's job to find.
//
// The grammar's rules, in brief:
//
//   - A fragment is one line of at most MaxBytes. Line breaks are refused,
//     so a fragment can never start a line of a saved script, where client
//     tools act on words such as GO or DELIMITER.
//   - Outside string literals, only ASCII words, unsigned decimal numbers,
//     the target's own quoted identifiers and a short operator set appear.
//     A run of operator characters must be one operator plus unary signs,
//     because PostgreSQL lexes such a run as a single operator.
//   - Names refer only to the gap table's own columns. Bare names match
//     exactly, after lower-casing on PostgreSQL. A bare word the target
//     reserves is never a column; a column with such a name is quoted.
//   - Functions come from a per-target allowlist with bounded arities, and
//     the "(" must follow the name directly, since MySQL parses "NOW ()"
//     differently. Quoted or qualified function names are refused.
//   - Types come from a per-target allowlist with bounded arguments.
//   - A predicate (comparison, AND, OR, NOT, IS NULL, IN, BETWEEN, LIKE)
//     is told apart from a value, so a check is a predicate, a default is
//     a value and a predicate is never a function argument.
//
// The tests pin these rules hermetically, fuzz the invariants, and run
// every accepted form against real engines when DSNs are configured (see
// engine_test.go).
package fragment

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/logging"
)

// Limits on one fragment. They bound the work the grammar does and keep
// fragments to the size of one expression or type.
const (
	MaxBytes  = 4096 // whole fragment
	MaxTokens = 512  // lexical tokens
	MaxDepth  = 32   // nesting of parentheses, operators, calls and CASE
	maxList   = 64   // IN-list items and CASE branches
	maxArgs   = 16   // function arguments
	maxWord   = 128  // bytes in one bare or quoted identifier
	maxString = 1024 // bytes inside one string literal
	maxDigits = 40   // digits in one number
)

// Context describes the gap a fragment fills.
type Context struct {
	// Target is the canonical target dialect: "postgres", "mssql" or "mysql".
	Target string
	// Kind is the gap kind; it selects the production (value, boolean or
	// type).
	Kind gaps.Kind
	// Columns are the physical column names of the gap's own table, as the
	// target will see them. A fragment may refer to these columns and to no
	// other name. Type and default gaps ignore them: a column default may
	// name no column, since PostgreSQL and SQL Server refuse one there.
	Columns []string
}

// Code is a fixed refusal code. Codes never carry fragment text, so they
// are safe to log, store in evidence and return to a model.
type Code string

// Refusal codes. Codes documents each one.
const (
	CodeContext    Code = "fragment_context"
	CodeEmpty      Code = "fragment_empty"
	CodeTooLong    Code = "fragment_too_long"
	CodeEncoding   Code = "fragment_encoding"
	CodeCharacter  Code = "fragment_character"
	CodeComment    Code = "fragment_comment"
	CodeSeparator  Code = "fragment_separator"
	CodeLiteral    Code = "fragment_literal"
	CodeNumber     Code = "fragment_number"
	CodeIdentifier Code = "fragment_identifier"
	CodeColumn     Code = "fragment_column_unknown"
	CodeFunction   Code = "fragment_function_refused"
	CodeType       Code = "fragment_type_refused"
	CodeSyntax     Code = "fragment_syntax"
	CodeShape      Code = "fragment_shape"
	CodeLimit      Code = "fragment_limit"
)

// Codes is the registry of refusal codes: each code's meaning and the
// remedy a model or operator can apply.
var Codes = map[Code]string{
	CodeContext:    "The gap context is invalid (unknown target or kind, an index filter on a target without partial indexes, or no columns for a check, computed column or filter). Remedy: an SMT bug; report it.",
	CodeEmpty:      "The fragment is empty or only whitespace. Remedy: return one expression or type.",
	CodeTooLong:    "The fragment exceeds 4 KiB. Remedy: return a shorter expression.",
	CodeEncoding:   "The fragment is not valid UTF-8. Remedy: return plain UTF-8 text.",
	CodeCharacter:  "A character outside the grammar appears outside a string literal: a line break or other control character, non-ASCII text, a variable or parameter sign, a dollar sign, a backslash, a bitwise operator, a dot, or another dialect's identifier quote. Remedy: use only the allowed operators and the target's own identifier quotes.",
	CodeComment:    "The fragment contains a comment marker (--, /*, #). Remedy: remove comments.",
	CodeSeparator:  "The fragment contains a statement separator (;). Remedy: return one expression, not statements.",
	CodeLiteral:    "A string literal is unterminated, prefixed (N'', E'', X'' or a charset introducer), holds a backslash or control character, or is too long. Remedy: use a plain '...' literal with doubled quotes for escapes.",
	CodeNumber:     "A number is malformed: an exponent, hexadecimal, a leading or trailing point, letters attached, or too many digits. Remedy: use plain decimal digits with at most one point.",
	CodeIdentifier: "A bare word is a reserved word or is not allowed here, or a quoted identifier is empty, too long or malformed. Remedy: quote column names with the target's identifier quotes.",
	CodeColumn:     "A name refers to no column of the gap's own table, or a default refers to a column. Remedy: refer only to the supplied physical column names, and to none in a default.",
	CodeFunction:   "A function is not in the target's allowlist, has the wrong number of arguments, or is called through a quoted name. Remedy: use only allowlisted functions.",
	CodeType:       "A type is not in the target's allowlist or has invalid arguments. Remedy: use an allowlisted type with numeric arguments in range.",
	CodeSyntax:     "The text is not one expression of the grammar, for example unbalanced parentheses, a missing operand or trailing text. Remedy: return exactly one expression or type.",
	CodeShape:      "The production is the wrong shape for the gap: a boolean expression where a value is needed, a value where a predicate is needed, or a predicate as a function argument. Remedy: return the shape the gap kind asks for.",
	CodeLimit:      "The fragment exceeds the token, nesting, list or argument limits. Remedy: return a simpler expression.",
}

// Refusal is the error Check returns. Offset is the byte offset where the
// grammar stopped; it never includes fragment text.
type Refusal struct {
	Code   Code
	Offset int
}

func (r *Refusal) Error() string { return fmt.Sprintf("%s at byte %d", r.Code, r.Offset) }

func refuse(code Code, offset int) *Refusal { return &Refusal{Code: code, Offset: offset} }

// Check reports whether text is exactly one allowed production for the gap
// described by c. It returns nil when the fragment is accepted, and a
// *Refusal otherwise. Text is never modified, logged or echoed.
func Check(text string, c Context) error {
	err := check(text, c)
	if err != nil {
		logging.Debug("fragment refused: target=%s kind=%s code=%s offset=%d bytes=%d", c.Target, c.Kind, err.Code, err.Offset, len(text))
		return err
	}
	logging.Debug("fragment accepted: target=%s kind=%s bytes=%d", c.Target, c.Kind, len(text))
	return nil
}

func check(text string, c Context) *Refusal {
	d, ok := dialects[c.Target]
	if !ok || !c.Kind.Valid() || (c.Kind == gaps.IndexFilter && d.noFilter) {
		return refuse(CodeContext, 0)
	}
	var columns map[string]bool
	switch c.Kind {
	case gaps.Type:
		// A type names no column.
	case gaps.Default:
		// A column default may refer to no column: the empty set makes
		// every column name a CodeColumn refusal.
		columns = map[string]bool{}
	default:
		if columns, ok = columnSet(c.Columns); !ok {
			return refuse(CodeContext, 0)
		}
	}
	switch {
	case strings.TrimSpace(text) == "":
		return refuse(CodeEmpty, 0)
	case len(text) > MaxBytes:
		return refuse(CodeTooLong, MaxBytes)
	case !utf8.ValidString(text):
		return refuse(CodeEncoding, 0)
	}
	toks, err := lex(d, text)
	if err != nil {
		return err
	}
	if len(toks) > MaxTokens+1 { // the end-of-text token is not counted
		return refuse(CodeLimit, toks[MaxTokens].off)
	}
	p := &parser{d: d, toks: toks, columns: columns}
	switch c.Kind {
	case gaps.Type:
		err = p.typeName(false)
	default:
		var t shape
		t, err = p.expr()
		if err == nil {
			want := shapeValue
			if c.Kind == gaps.Check || c.Kind == gaps.IndexFilter {
				want = shapeBool
			}
			if t&want == 0 {
				err = refuse(CodeShape, 0)
			}
		}
	}
	if err == nil && p.peek().kind != tEnd {
		err = refuse(CodeSyntax, p.peek().off)
	}
	return err
}

// columnSet builds the set of the gap table's column names. It requires a
// non-empty list of distinct, non-empty, valid UTF-8 names without NUL
// bytes. Fragments match these names exactly (after lower-casing a bare
// PostgreSQL word), so exact duplicates are a malformed context.
func columnSet(columns []string) (map[string]bool, bool) {
	if len(columns) == 0 {
		return nil, false
	}
	set := make(map[string]bool, len(columns))
	for _, col := range columns {
		if col == "" || strings.ContainsRune(col, 0) || !utf8.ValidString(col) || set[col] {
			return nil, false
		}
		set[col] = true
	}
	return set, true
}
