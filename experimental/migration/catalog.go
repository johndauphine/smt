package migration

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/johndauphine/smt/internal/ddl"
	"github.com/johndauphine/smt/internal/expr"
)

const CatalogVersion = 1

type ColumnFact struct {
	Name, NativeType                    string
	Ordinal                             int
	Length, Precision, Scale, TimeScale *int64
	Nullable, Unsigned                  bool
	Default, Collation, Computed        string
	HasDefault, StoredComputed          bool
	Identity                            *IdentityFact
	OnUpdateClock                       bool `json:",omitempty"`
}

type IdentityFact struct {
	Mode, Seed, Increment string
	Min, Max, Cache       string
	Cycle                 bool
}

type ObjectKind string

const (
	PrimaryObject     ObjectKind = "primary"
	UniqueObject      ObjectKind = "unique"
	ForeignObject     ObjectKind = "foreign"
	CheckObject       ObjectKind = "check"
	IndexObject       ObjectKind = "index"
	UniqueIndexObject ObjectKind = "unique_index"
)

type CatalogObject struct {
	Name, Definition, Predicate  string
	Kind                         ObjectKind
	Columns, RefColumns          []string
	Desc                         []bool
	RefSchema, RefTable          string
	OnUpdate, OnDelete           string
	Enabled, Trusted, Deferrable bool
}

type CatalogGap struct {
	Table, Object, Reason string
}

type Setting struct {
	Name, Value string
}

// CatalogMetadata supplies read-only facts, never application row data. The
// catalog reader enumerates names first and requests details only for tables
// selected by the caller. Implementations must verify metadata visibility.
type CatalogMetadata interface {
	Environment(context.Context) (EngineProfile, []Setting, error)
	TableNames(context.Context, string) ([]string, error)
	Table(context.Context, string, string) (Table, []CatalogGap, error)
}

type ScopedCatalog struct {
	Metadata   CatalogMetadata
	Schema     string
	Include    []string
	Exclude    []string
	Provenance string
}

const (
	maxCatalogTables  = 256
	maxCatalogColumns = 1024
	maxCatalogObjects = 2048
	maxCatalogBytes   = 2 << 20
)

func (r ScopedCatalog) ReadCatalog(ctx context.Context) (Catalog, error) {
	if r.Metadata == nil || !validText(r.Schema) || !validText(r.Provenance) {
		return Catalog{}, fmt.Errorf("metadata reader requires scope and provenance")
	}
	for _, patterns := range [][]string{r.Include, r.Exclude} {
		for _, pattern := range patterns {
			if _, err := path.Match(pattern, ""); err != nil {
				return Catalog{}, fmt.Errorf("invalid table scope pattern")
			}
		}
	}
	profile, settings, err := r.Metadata.Environment(ctx)
	if err != nil {
		return Catalog{}, err
	}
	if _, ok := EngineCapabilities(profile.Engine); !ok || !validText(profile.Version) {
		return Catalog{}, fmt.Errorf("source engine version is unknown or unsupported")
	}
	names, err := r.Metadata.TableNames(ctx, r.Schema)
	if err != nil {
		return Catalog{}, err
	}
	if !validNames(names) {
		return Catalog{}, fmt.Errorf("invalid or duplicate catalog table name")
	}
	c := Catalog{Version: CatalogVersion, Engine: profile.Engine, Profile: profile, Provenance: r.Provenance,
		Settings: slices.Clone(settings)}
	c.Profile.Namespace = r.Schema
	slices.SortFunc(c.Settings, func(a, b Setting) int { return strings.Compare(a.Name, b.Name) })
	names = slices.Clone(names)
	slices.Sort(names)
	for _, name := range names {
		if matchesCatalogGlob(r.Exclude, name) || (len(r.Include) > 0 && !matchesCatalogGlob(r.Include, name)) {
			continue
		}
		if len(c.Tables) >= maxCatalogTables {
			return Catalog{}, fmt.Errorf("selected catalog exceeds the table limit")
		}
		table, gaps, err := r.Metadata.Table(ctx, r.Schema, name)
		if err != nil {
			return Catalog{}, err
		}
		if table.Name != name || len(table.ColumnFacts) == 0 || len(table.ColumnFacts) > maxCatalogColumns ||
			len(table.Objects) > maxCatalogObjects {
			return Catalog{}, fmt.Errorf("incomplete metadata for %q", name)
		}
		c.Gaps = append(c.Gaps, gaps...)
		c.Tables = append(c.Tables, normalizeTable(table))
	}
	if len(c.Tables) == 0 {
		return Catalog{}, fmt.Errorf("no base tables in the requested scope")
	}
	c.Gaps = append(c.Gaps, assessFacts(c)...)
	slices.SortFunc(c.Gaps, func(a, b CatalogGap) int {
		if order := strings.Compare(a.Table, b.Table); order != 0 {
			return order
		}
		if order := strings.Compare(a.Object, b.Object); order != 0 {
			return order
		}
		return strings.Compare(a.Reason, b.Reason)
	})
	c.Gaps = slices.Compact(c.Gaps)
	c.Description = describeCatalog(c)
	if len(c.Description) > maxCatalogBytes {
		return Catalog{}, fmt.Errorf("selected catalog exceeds the description limit")
	}
	return c, nil
}

func matchesCatalogGlob(patterns []string, value string) bool {
	for _, pattern := range patterns {
		if ok, _ := path.Match(pattern, value); ok {
			return true
		}
		if ok, _ := path.Match(strings.ToLower(pattern), strings.ToLower(value)); ok {
			return true
		}
	}
	return false
}

func normalizeTable(table Table) Table {
	table = cloneCatalog(Catalog{Tables: []Table{table}}).Tables[0]
	slices.SortFunc(table.ColumnFacts, func(a, b ColumnFact) int {
		if a.Ordinal < b.Ordinal {
			return -1
		}
		if a.Ordinal > b.Ordinal {
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})
	table.Columns = make([]string, 0, len(table.ColumnFacts))
	for _, column := range table.ColumnFacts {
		table.Columns = append(table.Columns, column.Name)
	}
	slices.SortFunc(table.Objects, func(a, b CatalogObject) int {
		if order := strings.Compare(string(a.Kind), string(b.Kind)); order != 0 {
			return order
		}
		return strings.Compare(a.Name, b.Name)
	})
	table.Constraints = nil
	for _, object := range table.Objects {
		if object.Kind != IndexObject && object.Kind != UniqueIndexObject {
			table.Constraints = append(table.Constraints, object.Name)
		}
	}
	return table
}

func describeCatalog(c Catalog) string {
	// Native declarations and expressions are data. This description contains
	// no connection details or executable rendering of the catalog.
	raw, _ := json.Marshal(struct {
		Version  int
		Engine   string
		Server   string
		Tables   []Table
		Settings []Setting
	}{CatalogVersion, c.Engine, c.Profile.Version, c.Tables, c.Settings})
	return string(raw)
}

func assessFacts(c Catalog) []CatalogGap {
	var gaps []CatalogGap
	if c.Engine == "mysql" {
		for _, setting := range c.Settings {
			if setting.Name == "foreign_key_checks" && setting.Value != "1" {
				gaps = append(gaps, CatalogGap{Reason: "foreign_key_enforcement_disabled"})
			}
		}
	}
	for _, table := range c.Tables {
		add := func(object, reason string) {
			gaps = append(gaps, CatalogGap{table.Name, object, reason})
		}
		var ordinal int
		for _, col := range table.ColumnFacts {
			if col.Ordinal <= ordinal || !validText(col.NativeType) {
				add(col.Name, "column_metadata_incomplete")
			}
			ordinal = col.Ordinal
			shape, typed := columnTypedShape(c.Engine, col)
			if columnCheck(c.Engine, table, col.Name) != "" {
				if _, ok := ddl.ScratchCheckCollation(c.Engine, col.Collation); !ok || !typed || shape.kind != Text || !shape.neutral && shape.special != "char" {
					add(col.Name, "text_check_collation_unsupported")
				}
			}
			if col.OnUpdateClock && (shape.special != "timestamp" || !col.HasDefault || col.Computed != "" || col.Identity != nil) {
				add(col.Name, "column_features_require_adapter")
			}
			if !numericType(col.NativeType) && !typed {
				add(col.Name, "type_or_collation_outside_compiler_scope")
			}
			// A typed default inside the expression IR is a literal or clock
			// SMT renders itself (see typedDefault); any other typed default
			// or identity still needs an adapter.
			if typed && col.HasDefault {
				if _, ok := typedDefault(c.Engine, shape, col.Default); !ok {
					add(col.Name, "typed_default_or_identity_requires_adapter")
				}
			} else if typed && col.Identity != nil {
				add(col.Name, "typed_default_or_identity_requires_adapter")
			}
			if typed && shape.kind == Text && c.Engine == "postgres" && !slices.Contains(c.Settings, Setting{"server_encoding", "UTF8"}) {
				add(col.Name, "text_encoding_unverified")
			}
			if numericType(col.NativeType) && (col.Precision == nil || col.Scale == nil || *col.Precision < 1 || *col.Scale < 0) {
				add(col.Name, "numeric_metadata_incomplete")
			}
			if !typed && col.HasDefault && !numericDefault(col.Default) {
				add(col.Name, "default_expression_outside_numeric_scope")
			}
			if _, err := generatedExpression(c.Engine, table, col); err != nil {
				add(col.Name, "computed_expression_requires_adapter")
			}
			if _, err := identityOptions(c.Engine, col); err != nil {
				add(col.Name, "identity_definition_incomplete")
			}
		}
		neutral := neutralColumns(c.Engine, table)
		for _, object := range table.Objects {
			// Only CHECK definitions and index filters are predicates; other
			// definitions name columns or index options. PostgreSQL reads a
			// CHECK through pg_get_constraintdef, which keeps the keyword.
			predicates := []string{object.Predicate}
			if object.Kind == CheckObject {
				definition := nativeCheckBody(c.Engine, object.Definition)
				name, kind := textCheck(c.Engine, expr.ParseCheck(definition, c.Engine))
				if name == "" || !slices.Contains(neutral, name) || !checkCastsAllowed(c.Engine, definition, checkClasses{text: true}) ||
					kind != "upper" && kind != "lower" && !(kind == "email" && c.Engine == "postgres") {
					predicates = append(predicates, definition)
				}
			}
			for _, predicate := range predicates {
				if strings.TrimSpace(predicate) != "" && !neutralPredicate(c.Engine, predicate, neutral) {
					add(object.Name, "text_predicate_outside_neutral_scope")
					break
				}
			}
			if !object.Enabled || !object.Trusted || object.Deferrable {
				add(object.Name, "constraint_or_index_state_requires_adapter")
			}
			if object.Predicate != "" {
				add(object.Name, "filtered_index_requires_adapter")
			}
			switch object.Kind {
			case ForeignObject:
				parent, found := c.table(object.RefTable)
				if !found || object.RefSchema != c.Profile.Namespace || len(object.Columns) == 0 ||
					len(object.Columns) != len(object.RefColumns) || !members(parent.Columns, object.RefColumns) ||
					!referentialAction(object.OnUpdate) || !referentialAction(object.OnDelete) {
					add(object.Name, "foreign_dependency_or_action_unverified")
				}
			case CheckObject:
				if !validText(object.Definition) {
					add(object.Name, "check_definition_missing")
				}
			case PrimaryObject, UniqueObject, IndexObject, UniqueIndexObject:
				if len(object.Columns) == 0 {
					add(object.Name, "key_columns_missing")
				}
			default:
				add(object.Name, "unsupported_catalog_object")
			}
			if !members(table.Columns, object.Columns) {
				add(object.Name, "object_column_binding_missing")
			}
		}
	}
	return gaps
}

// neutralColumns lists a table's neutral text columns.
func neutralColumns(engine string, table Table) []string {
	var names []string
	for _, col := range table.ColumnFacts {
		if shape, ok := columnTypedShape(engine, col); ok && shape.neutral {
			names = append(names, col.Name)
		}
	}
	return names
}

// mentionsAny reports whether text mentions any of the names, ignoring
// case. It over-approximates a column reference, which only keeps more
// predicates outside the scope.
func mentionsAny(text string, names []string) bool {
	lower := strings.ToLower(text)
	return slices.ContainsFunc(names, func(name string) bool {
		return strings.Contains(lower, strings.ToLower(name))
	})
}

// neutralPredicate reports whether a CHECK or index predicate uses the
// neutral columns only in ways whose answer is the same under every
// allowlisted collation: equality, inequality and IN lists between neutral
// columns, neutral string literals and NULL, plus IS [NOT] NULL, combined
// with AND, OR and NOT. Ordering comparisons, LIKE, functions (UPPER,
// CHAR(65)), numeric or hexadecimal literals and anything the expression
// parser does not recognize fall outside the scope when they touch a
// neutral column. A predicate that mentions no neutral column passes.
func neutralPredicate(engine, text string, neutral []string) bool {
	if len(neutral) == 0 {
		return true
	}
	names := map[string]bool{}
	for _, name := range neutral {
		names[strings.ToLower(name)] = true
	}
	n := expr.ParseCheck(text, engine)
	if !expr.Closed(n) {
		// Unparsed text: over-approximate a reference by substring match.
		return !mentionsAny(text, neutral)
	}
	// The parser drops PostgreSQL casts other than date and time, so a cast
	// to a domain, a number or "char" would be judged as plain equality.
	// Other engines have no :: syntax, so the check applies to every engine.
	if touchesNeutral(n, names) && !textCastsOnly(text) {
		return false
	}
	return neutralNode(n, names)
}

// textCastsOnly reports whether every PostgreSQL :: cast in text targets
// text or character varying, possibly as an array. Anything else, quoted
// or schema-qualified names included, counts as another cast.
func textCastsOnly(text string) bool {
	lower := strings.ToLower(text)
	for {
		i := strings.Index(lower, "::")
		if i < 0 {
			return true
		}
		lower = strings.TrimLeft(lower[i+2:], " ")
		// Read one word, or "character varying"; a keyword that follows the
		// type (IS NULL, IN) is not part of it.
		word := func(s string) (string, string) {
			end := strings.IndexFunc(s, func(r rune) bool { return (r < 'a' || r > 'z') && r != '_' })
			if end < 0 {
				end = len(s)
			}
			return s[:end], s[end:]
		}
		typ, rest := word(lower)
		if typ == "character" {
			if next, after := word(strings.TrimLeft(rest, " ")); next == "varying" {
				typ, rest = "character varying", after
			}
		}
		switch typ {
		case "text", "character varying", "varchar":
		default:
			return false
		}
		lower = rest
	}
}

// neutralNode checks one predicate node; see neutralPredicate.
func neutralNode(n expr.Node, names map[string]bool) bool {
	if !touchesNeutral(n, names) {
		return true
	}
	switch v := n.(type) {
	case expr.Paren:
		return neutralNode(v.X, names)
	case expr.Unary:
		switch v.Op {
		case "NOT":
			return neutralNode(v.X, names)
		case "IS NULL", "IS NOT NULL":
			return neutralIdent(v.X, names)
		}
	case expr.Binary:
		switch v.Op {
		case "AND", "OR":
			return neutralNode(v.L, names) && neutralNode(v.R, names)
		case "=", "<>", "!=":
			return neutralOperand(v.L, names) && neutralOperand(v.R, names) &&
				(neutralIdent(v.L, names) || neutralIdent(v.R, names))
		}
	case expr.In:
		if !neutralIdent(v.X, names) {
			return false
		}
		for _, item := range v.List {
			if !neutralOperand(item, names) {
				return false
			}
		}
		return true
	}
	return false
}

// neutralIdent reports whether n is a reference to a neutral column,
// possibly qualified or parenthesized.
func neutralIdent(n expr.Node, names map[string]bool) bool {
	for {
		p, ok := n.(expr.Paren)
		if !ok {
			break
		}
		n = p.X
	}
	id, ok := n.(expr.Ident)
	if !ok {
		return false
	}
	// A column name may itself contain a dot, so the full name counts as
	// well as the part after a qualifier.
	name := strings.ToLower(id.Name)
	if names[name] {
		return true
	}
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		return names[name[i+1:]]
	}
	return false
}

// neutralOperand reports whether n may stand beside a neutral column in an
// equality: a neutral column, a neutral string literal or NULL.
func neutralOperand(n expr.Node, names map[string]bool) bool {
	if neutralIdent(n, names) {
		return true
	}
	for {
		p, ok := n.(expr.Paren)
		if !ok {
			break
		}
		n = p.X
	}
	lit, ok := n.(expr.Lit)
	return ok && (lit.Kind == expr.LitNull || lit.Kind == expr.LitString && !lit.Bare && neutralText(lit.Str, -1))
}

// touchesNeutral reports whether any column reference under n names a
// neutral column.
func touchesNeutral(n expr.Node, names map[string]bool) bool {
	switch v := n.(type) {
	case expr.Ident:
		return neutralIdent(v, names)
	case expr.Paren:
		return touchesNeutral(v.X, names)
	case expr.Unary:
		return touchesNeutral(v.X, names)
	case expr.Binary:
		return touchesNeutral(v.L, names) || touchesNeutral(v.R, names)
	case expr.In:
		return touchesNeutral(v.X, names) || slices.ContainsFunc(v.List, func(m expr.Node) bool { return touchesNeutral(m, names) })
	case expr.Like:
		return touchesNeutral(v.X, names) || touchesNeutral(v.Pattern, names)
	case expr.Cast:
		return touchesNeutral(v.X, names)
	case expr.AtTimeZone:
		return touchesNeutral(v.X, names)
	case expr.Call:
		return slices.ContainsFunc(v.Args, func(m expr.Node) bool { return touchesNeutral(m, names) })
	}
	return false
}

func referentialAction(s string) bool {
	return slices.Contains([]string{"NO ACTION", "RESTRICT", "CASCADE", "SET NULL", "SET DEFAULT"}, s)
}

func numericType(native string) bool {
	base := strings.ToLower(strings.TrimSpace(native))
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	return slices.Contains([]string{"bigint", "smallint", "tinyint", "mediumint", "int", "integer", "decimal", "numeric"}, base)
}

func validInteger(raw string) bool {
	return validNumber(raw) && !strings.Contains(raw, ".")
}

func numericDefault(raw string) bool {
	raw = strings.TrimSpace(raw)
	for strings.HasPrefix(raw, "(") && strings.HasSuffix(raw, ")") {
		raw = strings.TrimSpace(raw[1 : len(raw)-1])
	}
	return validNumber(raw) || strings.EqualFold(raw, "null")
}

func members(names, values []string) bool {
	return !slices.ContainsFunc(values, func(v string) bool { return !slices.Contains(names, v) })
}
