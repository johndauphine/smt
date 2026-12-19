package fragment

import (
	"strings"
	"unicode/utf8"
)

// tokenKind classifies one lexical token.
type tokenKind int

const (
	tEnd    tokenKind = iota // end of text
	tNumber                  // unsigned decimal number
	tString                  // plain '...' literal
	tWord                    // bare ASCII word
	tQuoted                  // the target's own quoted identifier
	tOp                      // operator or punctuation
)

// token is one lexical token. text holds the operator, the bare word, the
// number's digits or the decoded identifier; string literal contents are
// never needed and are not kept. off is the token's byte offset and end
// the offset just past it.
type token struct {
	kind tokenKind
	text string
	off  int
	end  int
}

// operatorChars are the characters any of the three engines can fold into
// one operator token. PostgreSQL in particular lexes a run of them as one
// operator, so a run is accepted only when it is one known operator
// followed by unary signs (see lexOperator).
const operatorChars = "+-*/<>=~!@#%^&|`?"

// twoCharOps are the two-character operators of the grammar. "||" is
// accepted only on targets whose dialect sets concat.
var twoCharOps = []string{"<>", "!=", "<=", ">="}

// lex splits text into tokens for dialect d. It refuses every character
// that is not part of an allowed token, so the parser only ever sees the
// grammar's alphabet. The returned slice always ends with a tEnd token.
func lex(d *dialect, text string) ([]token, *Refusal) {
	var toks []token
	i := 0
	for i < len(text) {
		c := text[i]
		switch {
		case c == ' ' || c == '\t':
			i++
			continue
		case len(toks) > MaxTokens:
			// Stop early: the caller refuses on the count.
			return append(toks, token{kind: tEnd, off: i, end: i}), nil
		case c >= utf8.RuneSelf:
			return nil, refuse(CodeCharacter, i)
		case c < 0x20 || c == 0x7f:
			// Line breaks included: a fragment is one line, so it can
			// never start a line of a saved script, where client tools
			// act on GO, DELIMITER, backslash commands and the like.
			return nil, refuse(CodeCharacter, i)
		case c == ';':
			return nil, refuse(CodeSeparator, i)
		case c == '#':
			return nil, refuse(CodeComment, i)
		case c == '\'':
			end, err := lexString(d, text, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{kind: tString, off: i, end: end})
			i = end
		case c >= '0' && c <= '9':
			end, err := lexNumber(text, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{kind: tNumber, text: text[i:end], off: i, end: end})
			i = end
		case isWordStart(c):
			end := i
			for end < len(text) && isWordPart(text[end]) {
				end++
			}
			if end < len(text) && text[end] == '\'' {
				// N'..', E'..', X'..', B'..', _utf8mb4'..' and the like.
				return nil, refuse(CodeLiteral, i)
			}
			if end < len(text) && (text[end] >= utf8.RuneSelf || text[end] == '$') {
				// Engines allow these inside bare identifiers; the
				// grammar does not, and must not split the word here.
				return nil, refuse(CodeCharacter, end)
			}
			if end-i > maxWord {
				return nil, refuse(CodeIdentifier, i)
			}
			toks = append(toks, token{kind: tWord, text: text[i:end], off: i, end: end})
			i = end
		case c == d.quoteOpen:
			name, end, err := lexQuoted(d, text, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{kind: tQuoted, text: name, off: i, end: end})
			i = end
		case c == '(' || c == ')' || c == ',':
			toks = append(toks, token{kind: tOp, text: text[i : i+1], off: i, end: i + 1})
			i++
		case strings.IndexByte(operatorChars, c) >= 0:
			op, end, err := lexOperator(d, text, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{kind: tOp, text: op, off: i, end: i + len(op)})
			// Unary signs that followed in the same run become their
			// own tokens.
			for j := i + len(op); j < end; j++ {
				toks = append(toks, token{kind: tOp, text: text[j : j+1], off: j, end: j + 1})
			}
			i = end
		default:
			// Dots, backslashes, dollar signs, colons, braces, other
			// dialects' identifier quotes and the rest.
			return nil, refuse(CodeCharacter, i)
		}
	}
	return append(toks, token{kind: tEnd, off: len(text), end: len(text)}), nil
}

func isWordStart(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_'
}

func isWordPart(c byte) bool { return isWordStart(c) || c >= '0' && c <= '9' }

// lexString scans a plain '...' literal starting at i and returns the
// offset just past it. A doubled quote is the only escape. Backslashes are
// refused because MySQL treats them as escapes unless NO_BACKSLASH_ESCAPES
// is set, so their meaning depends on session state. Control characters
// are refused; other UTF-8 text is allowed inside the literal.
func lexString(d *dialect, text string, i int) (int, *Refusal) {
	j := i + 1
	for j < len(text) {
		c := text[j]
		switch {
		case c == '\'':
			if j+1 < len(text) && text[j+1] == '\'' {
				j += 2
				continue
			}
			if j-i-1 > maxString {
				return 0, refuse(CodeLiteral, i)
			}
			return j + 1, nil
		case c == '\\' || c < 0x20 || c == 0x7f:
			return 0, refuse(CodeLiteral, j)
		case d.sqlcmdVars && c == '$' && j+1 < len(text) && text[j+1] == '(':
			// sqlcmd expands $(VAR) even inside literals, environment
			// variables included, when a saved script is run through it.
			return 0, refuse(CodeLiteral, j)
		}
		j++
	}
	return 0, refuse(CodeLiteral, i)
}

// lexNumber scans an unsigned decimal number: digits, optionally one point
// followed by more digits. Exponents, hexadecimal, a trailing point and
// letters attached to the digits (which MySQL would read as an identifier)
// are refused.
func lexNumber(text string, i int) (int, *Refusal) {
	j := i
	for j < len(text) && text[j] >= '0' && text[j] <= '9' {
		j++
	}
	if j < len(text) && text[j] == '.' {
		j++
		start := j
		for j < len(text) && text[j] >= '0' && text[j] <= '9' {
			j++
		}
		if j == start {
			return 0, refuse(CodeNumber, i)
		}
	}
	if j < len(text) && (isWordPart(text[j]) || text[j] == '.' || text[j] == '\'' || text[j] >= utf8.RuneSelf) {
		return 0, refuse(CodeNumber, i)
	}
	if j-i > maxDigits {
		return 0, refuse(CodeNumber, i)
	}
	return j, nil
}

// lexQuoted scans a quoted identifier in the target's own quotes. A
// doubled closing quote is the only escape. The decoded name must be
// non-empty, at most maxWord bytes and free of control characters.
func lexQuoted(d *dialect, text string, i int) (string, int, *Refusal) {
	open, close := d.quoteOpen, d.quoteClose
	var b strings.Builder
	j := i + 1
	for j < len(text) {
		c := text[j]
		switch {
		case c == close:
			if j+1 < len(text) && text[j+1] == close {
				b.WriteByte(close)
				j += 2
				continue
			}
			name := b.String()
			if name == "" || len(name) > maxWord {
				return "", 0, refuse(CodeIdentifier, i)
			}
			return name, j + 1, nil
		case c < 0x20 || c == 0x7f:
			return "", 0, refuse(CodeIdentifier, j)
		case d.sqlcmdVars && c == '$' && j+1 < len(text) && text[j+1] == '(':
			return "", 0, refuse(CodeIdentifier, j)
		case c == open && open != close:
			// "[a[b]" is legal SQL Server, but nothing needs it.
			return "", 0, refuse(CodeIdentifier, j)
		}
		b.WriteByte(c)
		j++
	}
	return "", 0, refuse(CodeIdentifier, i)
}

// lexOperator reads the whole run of operator characters starting at i
// and returns the leading operator and the offset just past the run.
//
// PostgreSQL lexes such a run as one operator, trimming trailing + and -
// only when the run holds none of ~ ! @ # % ^ & | ` ?. So the grammar
// accepts a run only when it is one known operator followed by unary signs,
// and only when the operator itself contains none of those characters if
// signs follow. That keeps ">=-1" and "*-2" and refuses "%-2" and "!=-1",
// which PostgreSQL would read as unknown operators. Comment markers inside
// a run are refused as comments.
func lexOperator(d *dialect, text string, i int) (string, int, *Refusal) {
	end := i
	// A run ends at the target's own identifier quote: MySQL's backtick is
	// also an operator character, and `a`*`b` must still lex.
	for end < len(text) && text[end] != d.quoteOpen && strings.IndexByte(operatorChars, text[end]) >= 0 {
		end++
	}
	run := text[i:end]
	if k := strings.Index(run, "--"); k >= 0 {
		return "", 0, refuse(CodeComment, i+k)
	}
	if k := strings.Index(run, "/*"); k >= 0 {
		return "", 0, refuse(CodeComment, i+k)
	}
	if k := strings.IndexByte(run, '#'); k >= 0 {
		return "", 0, refuse(CodeComment, i+k)
	}
	op := ""
	for _, two := range twoCharOps {
		if strings.HasPrefix(run, two) {
			op = two
		}
	}
	if strings.HasPrefix(run, "||") {
		if !d.concat {
			return "", 0, refuse(CodeCharacter, i)
		}
		op = "||"
	}
	if op == "" {
		switch run[0] {
		case '+', '-', '*', '/', '%', '=', '<', '>':
			op = run[:1]
		default:
			// ~ ! @ ^ & | ` ? on their own: bitwise, regex, variable,
			// parameter or another dialect's quote.
			return "", 0, refuse(CodeCharacter, i)
		}
	}
	rest := run[len(op):]
	if rest == "" {
		return op, end, nil
	}
	if strings.Trim(rest, "+-") != "" || strings.ContainsAny(op, "!%|") {
		return "", 0, refuse(CodeSyntax, i)
	}
	return op, end, nil
}
