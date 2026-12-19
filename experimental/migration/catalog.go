package migration

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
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
			if !numericType(col.NativeType) && !typed {
				add(col.Name, "type_or_collation_outside_compiler_scope")
			}
			if typed && (col.HasDefault || col.Identity != nil) {
				add(col.Name, "typed_default_or_identity_requires_adapter")
			}
			if typed && shape.kind == Text && c.Engine == "postgres" && !slices.Contains(c.Settings, Setting{"server_encoding", "UTF8"}) {
				add(col.Name, "text_encoding_unverified")
			}
			if numericType(col.NativeType) && (col.Precision == nil || col.Scale == nil || *col.Precision < 1 || *col.Scale < 0) {
				add(col.Name, "numeric_metadata_incomplete")
			}
			if col.HasDefault && !numericDefault(col.Default) {
				add(col.Name, "default_expression_outside_numeric_scope")
			}
			if col.Computed != "" {
				add(col.Name, "computed_expression_requires_adapter")
			}
			if id := col.Identity; id != nil && (!validInteger(id.Seed) || !validInteger(id.Increment) ||
				id.Increment == "0" || id.Increment == "-0" ||
				(c.Engine == "postgres" && (!validInteger(id.Min) || !validInteger(id.Max) || !validInteger(id.Cache))) ||
				(id.Mode != "always" && id.Mode != "by_default" && id.Mode != "identity")) {
				add(col.Name, "identity_definition_incomplete")
			}
		}
		neutral := neutralColumns(c.Engine, table)
		for _, object := range table.Objects {
			for _, predicate := range []string{object.Definition, object.Predicate} {
				if predicate != "" && mentionsAny(predicate, neutral) && !neutralLiterals(predicate) {
					add(object.Name, "text_literal_outside_neutral_alphabet")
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

// neutralLiterals reports whether every single-quoted string literal in a
// predicate lies in the neutral alphabet, so that comparing it with a
// neutral column gives the same answer under every collation. A doubled
// quote inside a literal is itself outside the alphabet; an unterminated
// literal fails.
func neutralLiterals(text string) bool {
	for {
		start := strings.IndexByte(text, '\'')
		if start < 0 {
			return true
		}
		end := strings.IndexByte(text[start+1:], '\'')
		if end < 0 {
			return false
		}
		literal := text[start+1 : start+1+end]
		text = text[start+1+end+1:]
		if strings.HasPrefix(text, "'") || !neutralText(literal, -1) {
			return false
		}
	}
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
