package fragment

import (
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/ddl/gaps"
)

// refusalText is the only form a refusal's message may take: a fixed code
// and an offset, never fragment text.
var refusalText = regexp.MustCompile(`^fragment_[a-z_]+ at byte [0-9]+$`)

// outsideLiterals returns text with every string literal and quoted
// identifier blanked, using an independent scanner rather than the lexer,
// so the fuzz invariants do not trust the code under test.
func outsideLiterals(text string, open, close byte) string {
	var b strings.Builder
	for i := 0; i < len(text); i++ {
		c := text[i]
		if c != '\'' && c != open {
			b.WriteByte(c)
			continue
		}
		end := close
		if c == '\'' {
			end = '\''
		}
		b.WriteByte(' ')
		for i++; i < len(text); i++ {
			if text[i] == end {
				if i+1 < len(text) && text[i+1] == end {
					i++
					continue
				}
				break
			}
		}
	}
	return b.String()
}

// FuzzCheck asserts the grammar's safety invariants on arbitrary text for
// every target and kind:
//
//   - Check never panics and is deterministic;
//   - a refusal carries a registered code and never the text;
//   - accepted text is valid UTF-8 within the size limit, and outside its
//     literals holds only ASCII and none of the refused markers;
//   - surrounding whitespace never changes the decision.
func FuzzCheck(f *testing.F) {
	for _, tc := range acceptedCases {
		f.Add(tc.text)
	}
	for _, tc := range refusedCases {
		f.Add(tc.text)
	}
	kinds := []gaps.Kind{gaps.Default, gaps.Check, gaps.Computed, gaps.IndexFilter, gaps.Type}
	f.Fuzz(func(t *testing.T, text string) {
		for _, target := range []string{"postgres", "mssql", "mysql"} {
			d := dialects[target]
			for _, kind := range kinds {
				c := ctx(target, kind)
				err := Check(text, c)
				if again := Check(text, c); (err == nil) != (again == nil) {
					t.Fatalf("%s %s: not deterministic", target, kind)
				}
				if err != nil {
					var r *Refusal
					if !errors.As(err, &r) {
						t.Fatalf("%s %s: non-refusal error %T", target, kind, err)
					}
					if _, ok := Codes[r.Code]; !ok || !refusalText.MatchString(err.Error()) {
						t.Fatalf("%s %s: malformed refusal %q", target, kind, err.Error())
					}
					continue
				}
				if len(text) > MaxBytes {
					t.Fatalf("%s %s: accepted %d bytes", target, kind, len(text))
				}
				bare := outsideLiterals(text, d.quoteOpen, d.quoteClose)
				for _, marker := range []string{";", "--", "/*", "*/", "#", "\\", "$", "@", "::", "?", "{", "}", "&", "^", "~", "\x00"} {
					if strings.Contains(bare, marker) {
						t.Fatalf("%s %s: accepted text holds %q outside literals", target, kind, marker)
					}
				}
				for i := 0; i < len(bare); i++ {
					if bare[i] == '.' && (i == 0 || i+1 == len(bare) || !isDigit(bare[i-1]) || !isDigit(bare[i+1])) {
						t.Fatalf("%s %s: accepted a point outside a number", target, kind)
					}
					if bare[i] >= 0x80 || bare[i] < 0x20 && bare[i] != '\t' {
						t.Fatalf("%s %s: accepted byte 0x%02x outside literals", target, kind, bare[i])
					}
				}
				// The wrapper invariant: parentheses outside literals
				// balance and never close one SMT opened.
				depth := 0
				for i := 0; i < len(bare); i++ {
					switch bare[i] {
					case '(':
						depth++
					case ')':
						depth--
					}
					if depth < 0 {
						t.Fatalf("%s %s: accepted text closes an outer parenthesis", target, kind)
					}
				}
				if depth != 0 {
					t.Fatalf("%s %s: accepted text leaves a parenthesis open", target, kind)
				}
				if target != "postgres" && strings.Contains(bare, "||") {
					t.Fatalf("%s %s: accepted ||", target, kind)
				}
				if len(text)+2 <= MaxBytes && Check(" "+text+"\t", c) != nil {
					t.Fatalf("%s %s: padding changed the decision", target, kind)
				}
			}
		}
	})
}

// TestGeneratedFragmentsAccepted checks the grammar against its own
// generator: every fragment the generator builds must be accepted. The
// engine test runs the same generator against real databases.
func TestGeneratedFragmentsAccepted(t *testing.T) {
	for _, target := range []string{"postgres", "mssql", "mysql"} {
		g := newGenerator(target, 1)
		for i := 0; i < 2000; i++ {
			kind, text := g.fragment()
			if err := Check(text, ctx(target, kind)); err != nil {
				t.Fatalf("%s %s %q: generated fragment refused: %v", target, kind, text, err)
			}
		}
	}
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }
