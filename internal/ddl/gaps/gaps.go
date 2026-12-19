// Package gaps records the places where SMT's deterministic DDL renderer
// cannot translate a source construct for the target, and fills them.
//
// It is phase 2 of docs/hybrid-ai-migration-plan.md. A renderer in gap mode
// (ddl.Renderer.WithGaps) does not stop at the first untranslatable site.
// It asks Sites to resolve the site instead:
//
//   - with no fill for the site, Sites records a Gap and returns a
//     placeholder, so the render completes as a skeleton plus a gap list;
//   - with a fill, Sites returns the fill, and the renderer places it
//     verbatim inside the site's fixed wrapper (for example the parentheses
//     of DEFAULT (...) or CHECK (...)).
//
// Every byte outside a gap site comes from the deterministic renderer, so a
// filled render equals its skeleton with each placeholder replaced by its
// fill. Placeholders carry a random per-Sites nonce, so no source text can
// forge one. Validating fills (the fragment grammar) is phase 3's job; this
// package only places them.
//
// The package is a leaf below internal/ddl and internal/ddl/postgres, so
// both renderers share one Gap model.
package gaps

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/johndauphine/smt/internal/driver"
)

// Kind names what the renderer could not translate, and so what shape of
// fragment fills the site.
type Kind string

const (
	// Default is a column DEFAULT; the fill is one value expression.
	Default Kind = "default"
	// Check is a CHECK constraint; the fill is one boolean expression.
	Check Kind = "check"
	// Computed is a computed (generated) column; the fill is one value
	// expression. The storage class follows the source column, so the
	// fill never chooses it.
	Computed Kind = "computed"
	// IndexFilter is a filtered (partial) index predicate; the fill is one
	// boolean expression.
	IndexFilter Kind = "index_filter"
	// Type is a column whose source type has no target mapping; the fill
	// is one type declaration.
	Type Kind = "type"
)

// kindRank orders gap lists in the order the plan admits the kinds.
var kindRank = map[Kind]int{Default: 0, Check: 1, Computed: 2, IndexFilter: 3, Type: 4}

// Valid reports whether k is one of the kinds above.
func (k Kind) Valid() bool {
	_, ok := kindRank[k]
	return ok
}

// ColumnRef is a source column a gap involves, with its source type.
type ColumnRef struct {
	Name       string `json:"name"`
	SourceType string `json:"source_type"`
}

// Gap is one untranslatable site.
type Gap struct {
	// ID is stable for the same kind, table and site, across runs and
	// processes. See SiteID.
	ID   string `json:"id"`
	Kind Kind   `json:"kind"`
	// Table is the source table name.
	Table string `json:"table"`
	// Column is the column for Default, Computed and Type gaps.
	Column string `json:"column,omitempty"`
	// Object is the constraint or index name for Check and IndexFilter gaps.
	Object string `json:"object,omitempty"`
	// SourceExpr is the source-dialect expression, or the source type for
	// a Type gap.
	SourceExpr string `json:"source_expr"`
	// Source and Target are the canonical dialect names.
	Source string `json:"source"`
	Target string `json:"target"`
	// Columns lists the source columns the gap involves: the column itself
	// for Default, Computed and Type gaps (plus any it mentions), and every
	// column of the table whose name the expression mentions otherwise.
	Columns []ColumnRef `json:"columns,omitempty"`
	// Reason is the renderer's own explanation of why the site is a gap.
	Reason string `json:"reason"`
}

// Site returns the column or object the gap belongs to.
func (g Gap) Site() string {
	if g.Column != "" {
		return g.Column
	}
	return g.Object
}

// SiteID is a gap's stable ID: the kind, then the first 12 bytes of the
// SHA-256 of the length-prefixed table and site names. Names come from the
// source catalog and may hold any text; hashing keeps IDs short, printable
// and safe to put in prompts, JSON and logs, while staying stable across
// runs, and the length prefixes keep the name boundaries unambiguous.
func SiteID(kind Kind, table, site string) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%d:%s%d:%s", kind, len(table), table, len(site), site))
	return string(kind) + "_" + hex.EncodeToString(sum[:12])
}

// Sites collects gaps during one render and supplies fills for them. It is
// safe for concurrent use, because SMT renders objects concurrently.
//
// The renderers record gaps in a scope (Begin) for each object they render
// and commit the scope only when that render succeeds, so a failed render
// leaves no gap behind that appears in no skeleton.
type Sites struct {
	mu     sync.Mutex
	nonce  string
	fills  map[string]string // read-only after NewSites; shared with scopes
	used   map[string]bool
	gaps   map[string]Gap
	parent *Sites // nil for the root
	// committed marks a scope whose gaps have moved to its parent. It
	// refuses further use, so no gap is resolved into a scope after the
	// fact and silently lost.
	committed bool
}

// NewSites returns a Sites with the given fills, keyed by gap ID. A nil or
// empty map collects a skeleton. Fill text is placed verbatim, so it must
// already have passed the fragment grammar for its gap.
func NewSites(fills map[string]string) (*Sites, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("gap placeholder nonce: %w", err)
	}
	s := &Sites{nonce: hex.EncodeToString(raw[:]), fills: make(map[string]string, len(fills)),
		used: make(map[string]bool), gaps: make(map[string]Gap)}
	for id, fill := range fills {
		if strings.TrimSpace(fill) == "" {
			return nil, fmt.Errorf("fill for gap %s is empty", id)
		}
		if strings.Contains(fill, s.nonce) {
			return nil, fmt.Errorf("fill for gap %s holds a placeholder", id)
		}
		s.fills[id] = fill
	}
	return s, nil
}

// Placeholder is the text a skeleton holds at an unfilled gap site. It is
// never valid SQL, and its nonce is unknown to the source catalog.
func (s *Sites) Placeholder(id string) string {
	return "<<smt-gap:" + s.nonce + ":" + id + ">>"
}

// Begin opens a scope for one object's render. Gaps resolved in the scope
// share s's placeholders and fills, and reach s only through Commit. A
// scope that is never committed is simply dropped.
func (s *Sites) Begin() *Sites {
	return &Sites{nonce: s.nonce, fills: s.fills, used: make(map[string]bool), gaps: make(map[string]Gap), parent: s}
}

// Commit merges a scope's gaps and consumed fills into the Sites it was
// opened from. It refuses a gap that conflicts with one already there, a
// second commit, and a commit into a scope that was itself committed
// (inner scopes must commit first). A scope is committed at most once.
func (s *Sites) Commit() error {
	if s.parent == nil {
		return fmt.Errorf("commit of a gap collector that is not a scope")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.committed {
		return fmt.Errorf("gap scope committed twice")
	}
	p := s.parent
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.committed {
		return fmt.Errorf("gap scope committed after its enclosing scope")
	}
	for id, g := range s.gaps {
		if prior, ok := p.gaps[id]; ok && !sameGap(prior, g) {
			return conflictError(prior, g)
		}
	}
	for id, g := range s.gaps {
		p.gaps[id] = g
	}
	for id := range s.used {
		p.used[id] = true
	}
	s.committed = true
	return nil
}

// lookup returns the gap recorded under id in s or any enclosing Sites. A
// nil s finds nothing.
func (s *Sites) lookup(id string) (Gap, bool) {
	for c := s; c != nil; c = c.parent {
		c.mu.Lock()
		g, ok := c.gaps[id]
		c.mu.Unlock()
		if ok {
			return g, true
		}
	}
	return Gap{}, false
}

// Resolve records g and returns the text to place at its site: the fill
// when one was supplied, otherwise the placeholder. The ID is derived here
// from the gap's kind, table and site. Rendering the same site twice is
// allowed when it yields the same gap; a different gap under the same ID
// is refused.
func (s *Sites) Resolve(g Gap) (string, error) {
	if !g.Kind.Valid() || g.Table == "" || g.Site() == "" {
		return "", fmt.Errorf("incomplete gap: kind %q, table %q, site %q", g.Kind, g.Table, g.Site())
	}
	g.ID = SiteID(g.Kind, g.Table, g.Site())
	// Enclosing scopes are checked without s's lock (Commit re-checks them
	// atomically); s's own gaps are checked and updated under one lock, so
	// concurrent Resolve calls on one Sites cannot both record a conflict.
	if prior, ok := s.parent.lookup(g.ID); ok && !sameGap(prior, g) {
		return "", conflictError(prior, g)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.committed {
		return "", fmt.Errorf("gap resolved in a committed scope")
	}
	if prior, ok := s.gaps[g.ID]; ok && !sameGap(prior, g) {
		return "", conflictError(prior, g)
	}
	s.gaps[g.ID] = g
	if fill, ok := s.fills[g.ID]; ok {
		s.used[g.ID] = true
		return fill, nil
	}
	return s.Placeholder(g.ID), nil
}

// conflictError explains two different gaps under one ID, naming the site
// and the first field that differs.
func conflictError(a, b Gap) error {
	field := "reason"
	switch {
	case a.SourceExpr != b.SourceExpr:
		field = "source expression"
	case a.Source != b.Source || a.Target != b.Target:
		field = "dialects"
	case !slices.Equal(a.Columns, b.Columns):
		field = "involved columns"
	}
	return fmt.Errorf("%s gap %s at %s.%s was rendered twice with a different %s", a.Kind, a.ID, a.Table, a.Site(), field)
}

func sameGap(a, b Gap) bool {
	return a.ID == b.ID && a.Kind == b.Kind && a.Table == b.Table && a.Column == b.Column && a.Object == b.Object &&
		a.SourceExpr == b.SourceExpr && a.Source == b.Source && a.Target == b.Target &&
		slices.Equal(a.Columns, b.Columns) && a.Reason == b.Reason
}

// Gaps returns every gap recorded so far, ordered by table, then kind in
// admission order, then site.
func (s *Sites) Gaps() []Gap {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Gap, 0, len(s.gaps))
	for _, g := range s.gaps {
		out = append(out, g)
	}
	slices.SortFunc(out, func(a, b Gap) int {
		if c := strings.Compare(a.Table, b.Table); c != 0 {
			return c
		}
		if c := kindRank[a.Kind] - kindRank[b.Kind]; c != 0 {
			return c
		}
		return strings.Compare(a.Site(), b.Site())
	})
	return out
}

// Unfilled returns the recorded gaps that had no fill.
func (s *Sites) Unfilled() []Gap {
	var out []Gap
	for _, g := range s.Gaps() {
		s.mu.Lock()
		_, filled := s.fills[g.ID]
		s.mu.Unlock()
		if !filled {
			out = append(out, g)
		}
	}
	return out
}

// Unused returns, sorted, the IDs of fills that no gap site consumed. A
// composed render must have none: a fill for a site that the renderer
// translated itself would otherwise be silently dropped.
func (s *Sites) Unused() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for id := range s.fills {
		if !s.used[id] {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// Compose replaces each placeholder in skeleton with the gap's fill. It is
// the reference for a filled render: rendering with the same fills must
// produce exactly this text, which proves byte for byte that the renderer
// changed nothing outside the sites because of the fills. It does not prove
// that a fill stays syntactically inside its site (a fill such as "1) --"
// would not); keeping fills contained is the fragment grammar's job (phase
// 3). Every placeholder must occur exactly once and have a fill.
func (s *Sites) Compose(skeleton string, fills map[string]string) (string, error) {
	out := skeleton
	for _, g := range s.Gaps() {
		placeholder := s.Placeholder(g.ID)
		if strings.Count(out, placeholder) != 1 {
			return "", fmt.Errorf("gap %s does not occur exactly once in the skeleton", g.ID)
		}
		fill, ok := fills[g.ID]
		if !ok {
			return "", fmt.Errorf("gap %s has no fill", g.ID)
		}
		out = strings.Replace(out, placeholder, fill, 1)
	}
	if strings.Contains(out, "<<smt-gap:"+s.nonce+":") {
		return "", fmt.Errorf("skeleton holds a placeholder for an unrecorded gap")
	}
	return out, nil
}

// Involving lists the columns a column-level gap involves: col itself, then
// every other column of table that expr mentions.
func Involving(col driver.Column, expr string, table []driver.Column) []ColumnRef {
	out := []ColumnRef{Ref(col)}
	for _, ref := range Mentioned(expr, table) {
		if !strings.EqualFold(ref.Name, col.Name) {
			out = append(out, ref)
		}
	}
	return out
}

// UnknownTypeError is the renderers' "unsupported source type" error under
// the fail policy. Its text is the renderers' historical message, so
// default output and errors are unchanged; it unwraps to
// canonical.ErrUnknownType so gap mode can recognise it.
type UnknownTypeError struct {
	DataType string
	cause    error
}

// NewUnknownTypeError returns the error for dataType, wrapping cause (the
// canonical mapper's ErrUnknownType).
func NewUnknownTypeError(dataType string, cause error) error {
	return &UnknownTypeError{DataType: dataType, cause: cause}
}

func (e *UnknownTypeError) Error() string {
	return fmt.Sprintf("unsupported source type %q", e.DataType)
}

func (e *UnknownTypeError) Unwrap() error { return e.cause }

// Ref describes a source column for a gap: its name and source type.
func Ref(col driver.Column) ColumnRef {
	return ColumnRef{Name: col.Name, SourceType: SourceType(col)}
}

// SourceType renders a column's source type with its length, precision and
// scale, for people and models reading a gap. It is a description, never
// DDL.
func SourceType(col driver.Column) string {
	dt := strings.TrimSpace(col.DataType)
	switch {
	case col.Precision > 0 && col.Scale > 0:
		dt += "(" + strconv.Itoa(col.Precision) + "," + strconv.Itoa(col.Scale) + ")"
	case col.MaxLength == -1:
		dt += "(max)"
	case col.MaxLength > 0:
		dt += "(" + strconv.Itoa(col.MaxLength) + ")"
	case col.Precision > 0 && precisionTypes[strings.ToLower(dt)]:
		dt += "(" + strconv.Itoa(col.Precision) + ")"
	case col.DatetimePrecision != nil:
		dt += "(" + strconv.Itoa(*col.DatetimePrecision) + ")"
	}
	if col.IsUnsigned {
		dt += " unsigned"
	}
	if len(col.EnumValues) > 0 {
		dt += " " + strings.Join(col.EnumValues, "|")
	}
	return dt
}

// precisionTypes take a precision alone. Integer types also carry a
// catalog precision, which is not part of how they are written.
var precisionTypes = map[string]bool{"decimal": true, "numeric": true, "dec": true, "number": true, "float": true}

// Mentioned returns the columns of table whose names occur in expr as an
// identifier, quoted or not, outside string literals, in table order. The
// scan is lexical: it tells a model which columns an expression involves,
// and it is not a parser.
func Mentioned(expr string, table []driver.Column) []ColumnRef {
	words := identifiers(expr)
	var out []ColumnRef
	for _, col := range table {
		if words[strings.ToLower(col.Name)] {
			out = append(out, Ref(col))
		}
	}
	return out
}

// identifiers returns the lowercased identifiers in expr: bare words, and
// the contents of "...", [...] and `...` quotes, skipping '...' literals.
func identifiers(expr string) map[string]bool {
	out := make(map[string]bool)
	for i := 0; i < len(expr); {
		ch := expr[i]
		switch {
		case ch == '\'':
			i = skipQuoted(expr, i, '\'')
		case ch == '"' || ch == '`' || ch == '[':
			closing := ch
			if ch == '[' {
				closing = ']'
			}
			end := skipQuoted(expr, i, closing)
			innerEnd := end
			if end > i+1 && expr[end-1] == closing {
				innerEnd = end - 1 // drop the closing quote; an unterminated run keeps its last byte
			}
			inner := expr[i+1 : max(i+1, innerEnd)]
			inner = strings.ReplaceAll(inner, string(closing)+string(closing), string(closing))
			out[strings.ToLower(inner)] = true
			i = end
		case isWordByte(ch):
			start := i
			for i < len(expr) && isWordByte(expr[i]) {
				i++
			}
			out[strings.ToLower(expr[start:i])] = true
		default:
			i++
		}
	}
	return out
}

// skipQuoted returns the index just past the quoted run opened at expr[i],
// treating a doubled closing quote as an escape. An unterminated run ends
// at the end of expr.
func skipQuoted(expr string, i int, closing byte) int {
	for j := i + 1; j < len(expr); j++ {
		if expr[j] != closing {
			continue
		}
		if j+1 < len(expr) && expr[j+1] == closing {
			j++
			continue
		}
		return j + 1
	}
	return len(expr)
}

func isWordByte(ch byte) bool {
	return ch == '_' || ch == '$' || ch == '#' || ch == '@' || ch >= '0' && ch <= '9' ||
		ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= 0x80
}
