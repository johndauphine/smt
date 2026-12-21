package migration

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// sharedReadback adapts only the target comparison view. Keep the original
// catalog (including the native declarations and findings) for evidence.
// Unknown driver findings always survive. Reassess all adjusted facts.
func sharedReadback(actual Catalog, names NameMap) Catalog {
	c := cloneCatalog(actual)
	prior := assessFacts(actual)
	c.Gaps = slices.DeleteFunc(c.Gaps, func(g CatalogGap) bool { return slices.Contains(prior, g) })
	for i := range c.Tables {
		t := &c.Tables[i]
		if c.Engine == "mysql" {
			// InnoDB adds a nonunique support index when the referencing columns
			// are not already a left prefix of a key. Never remove an explicit index.
			var keep []CatalogObject
			for _, o := range t.Objects {
				if !implicitForeignIndex(*t, o, names) {
					keep = append(keep, o)
				}
			}
			t.Objects = keep
		}
		if c.Engine != "mssql" {
			continue
		}
		for j := range t.ColumnFacts {
			f := &t.ColumnFacts[j]
			if f.NativeType == "nchar" && f.Length != nil && *f.Length > 0 && *f.Length%2 == 0 {
				// sys.columns reports NCHAR in bytes. Compare fixed ASCII characters.
				f.NativeType = "char"
				*f.Length /= 2
			}
			if f.Computed != "" && f.NativeType == "decimal" && f.Precision != nil && f.Scale != nil {
				// Only the outer conversion to the exact catalog result type is
				// redundant. The closed expression parser still checks the entire body.
				prefix := fmt.Sprintf("(CONVERT([decimal](%d,%d),", *f.Precision, *f.Scale)
				if len(f.Computed) > len(prefix)+2 && strings.EqualFold(f.Computed[:len(prefix)], prefix) && strings.HasSuffix(f.Computed, "))") {
					f.Computed = f.Computed[len(prefix) : len(f.Computed)-2]
				} else {
					c.Gaps = append(c.Gaps, CatalogGap{t.Name, f.Name, "generated_result_conversion_missing"})
				}
			}
		}
		for j := range t.Objects {
			obj := &t.Objects[j]
			if obj.Kind == CheckObject {
				if col := sqlServerEmailColumn(obj.Definition); col != "" {
					// A comparison-only IR spelling, never executable SQL.
					obj.Definition = "[" + col + "] REGEXP '" + emailPOSIX + "'"
				}
			}
		}
	}
	for _, g := range assessFacts(c) {
		t, _ := c.table(g.Table)
		f, ok := columnFact(t, g.Object)
		if ok {
			shape, typed := columnTypedShape(c.Engine, f)
			if g.Reason == "typed_default_or_identity_requires_adapter" && typed && f.HasDefault && f.Identity == nil && sharedReadDefault(c.Engine, shape, f) != "" {
				continue
			}
			// SQL Server can back an unsigned BIGINT with decimal(20,0) IDENTITY.
			if g.Reason == "identity_definition_incomplete" && c.Engine == "mssql" && f.Identity != nil && !f.Nullable && !f.HasDefault && f.Computed == "" {
				n, err := numericColumnShape(c.Engine, f)
				_, idErr := identitySQL(c.Engine, f.Identity)
				if err == nil && idErr == nil && n == (numericShape{precision: 20}) {
					continue
				}
			}
		}
		if g.Reason == "text_predicate_outside_neutral_scope" && slices.ContainsFunc(t.Objects, func(o CatalogObject) bool {
			if o.Kind != CheckObject || o.Name != g.Object || o.Predicate != "" {
				return false
			}
			col, kind := nativeTextCheck(c.Engine, o.Definition)
			return col != "" && kind == "email"
		}) {
			continue
		}
		c.Gaps = append(c.Gaps, g)
	}
	return c
}

var sqlServerEmail = regexp.MustCompile(`^\(\[([a-zA-Z][a-zA-Z0-9_]*)\] like '_%@_%\._%' AND NOT \[([a-zA-Z][a-zA-Z0-9_]*)\] like '%@%@%' AND NOT \[([a-zA-Z][a-zA-Z0-9_]*)\] like '%\[ \t\]%'\)$`)

func sqlServerEmailColumn(raw string) string {
	m := sqlServerEmail.FindStringSubmatch(raw)
	if m != nil && m[1] == m[2] && m[2] == m[3] {
		return m[1]
	}
	return ""
}

func implicitForeignIndex(t Table, o CatalogObject, names NameMap) bool {
	if o.Kind != IndexObject || o.Definition != "BTREE" || o.Predicate != "" || !o.Enabled || !o.Trusted || o.Deferrable || len(o.Columns) == 0 || slices.Contains(o.Desc, true) {
		return false
	}
	for _, n := range names.Names {
		if n.Kind == "index" && n.Physical == o.Name {
			table, _ := names.lookup("table", n.Table, n.Table)
			if table == t.Name {
				return false
			}
		}
	}
	return slices.ContainsFunc(t.Objects, func(fk CatalogObject) bool {
		return fk.Kind == ForeignObject && fk.Name == o.Name && slices.Equal(o.Columns, fk.Columns)
	})
}

// Extra target-only spellings. Presence, value and type must all match the
// corresponding source class. Never pass target metadata to a renderer.
func sharedReadDefault(engine string, d typedShape, f ColumnFact) string {
	raw := f.Default
	switch {
	case engine == "mysql" && d.special == "json":
		if raw == "json_array()" {
			return "empty:array"
		}
		if raw == "json_object()" {
			return "empty:object"
		}
	case d.special == "char" && d.length == 36:
		if engine == "postgres" && raw == "gen_random_uuid()" || engine == "mssql" && raw == "(newid())" {
			return "uuid:random"
		}
	case d.neutral && d.special == "":
		if engine == "mssql" && d.length == -1 && raw == "('{}')" {
			return "empty:text"
		}
		var v string
		if engine == "mssql" && strings.HasPrefix(raw, "('") && strings.HasSuffix(raw, "')") {
			v = strings.TrimSuffix(strings.TrimPrefix(raw, "('"), "')")
		} else if engine == "postgres" && strings.HasPrefix(raw, "'") && strings.HasSuffix(raw, "'::text") {
			v = strings.TrimSuffix(strings.TrimPrefix(raw, "'"), "'::text")
		}
		if memberName.MatchString(v) {
			return "text:" + v
		}
	}
	return ""
}

// projectSharedShape translates only the expected fields of each named
// column. Object bindings, order, checks, indexes, keys and all other fields
// still undergo the ordinary structural comparison.
func projectSharedShape(source, actual Catalog, names NameMap, want, got []comparisonTable) {
	if len(want) != len(got) {
		return
	}
	for _, t := range source.Tables {
		physical, _ := names.lookup("table", t.Name, t.Name)
		i := slices.IndexFunc(want, func(w comparisonTable) bool { return w.Name == physical })
		if i < 0 || got[i].Name != physical || len(want[i].Columns) != len(got[i].Columns) {
			continue
		}
		for j, c := range t.ColumnFacts {
			w, g := &want[i].Columns[j], got[i].Columns[j]
			if w.Name != g.Name {
				continue
			}
			if w.CheckCollation != "" {
				w.CheckCollation = sharedCollation(actual.Engine, c.Collation)
				if actual.Engine == "postgres" {
					for _, setting := range actual.Settings {
						if setting.Name == "lc_collate" && sharedLocale(setting.Value) {
							w.CheckCollation += ":" + setting.Value
						}
					}
				}
			}
			if c.Identity != nil {
				if source.Engine == "mysql" {
					w.Identity.Mode = "generated"
				}
				if actual.Engine == "mysql" {
					w.Identity.Mode = "by_default"
				}
				if source.Engine == "mysql" && actual.Engine == "postgres" && w.Bits == 64 && w.Unsigned && g.Bits == 64 {
					w.Unsigned = false
				}
			}
			if c.Computed != "" && actual.Engine == "postgres" {
				w.Stored = true
			}
			if source.Engine == "mysql" {
				w.OnUpdateClock = false
			}
			if s, ok := columnTypedShape(source.Engine, c); ok {
				projectSharedType(source.Engine, actual.Engine, s, w)
			}
		}
	}
}

func sharedLocale(name string) bool {
	switch name {
	case "C", "POSIX", "C.UTF-8", "C.utf8", "en_US.utf8", "en_US.UTF-8":
		return true
	}
	return false
}

func projectSharedType(src, dst string, s typedShape, w *comparisonColumn) {
	if s.joined && dst == "mssql" {
		// Both operands are proven non-null by generatedExpression.
		w.Nullable = false
	}
	set := func(name string, kind ValueKind, length, scale int64) {
		w.TypedDeclaration = fmt.Sprintf("%s(%d,%d)", kind, length, scale)
		if name != "" {
			w.TypedDeclaration = name + ":" + w.TypedDeclaration
		}
	}
	switch s.special {
	case "char": // Compared as fixed-width with the exact length.
	case "money", "smallmoney":
		w.TypedDeclaration = ""
		w.Precision, w.Scale = 19, 4
		if s.special == "smallmoney" {
			w.Precision = 10
		}
	case "real", "float", "double precision", "double":
		single := s.special == "real" || src == "mysql" && s.special == "float"
		target := map[string]string{"postgres": "double precision", "mysql": "double", "mssql": "float"}[dst]
		if single {
			target = "real"
			if dst == "mysql" {
				target = "float"
			}
		}
		set(target, Number, 0, 0)
	case "text", "ntext":
		set("", Text, -1, 0)
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "image":
		if dst == "postgres" || s.length == 0 {
			set("", Bytes, 0, 0)
		}
	case "datetime", "smalldatetime":
		set("", LocalTimestamp, 0, 6)
	case "timestamp":
		set("", LocalTimestamp, 0, s.timeScale)
	case "enum", "set":
		length := s.length
		if dst == "postgres" {
			length = -1
		}
		set("", Text, length, 0)
		if w.HasDefault {
			w.Default = "text:" + strings.TrimPrefix(w.Default, s.special+":")
		}
	case "uuid":
		if dst == "mysql" {
			name := "char"
			if w.Default == "uuid:random" {
				name = "uuid_char"
				w.Default = "uuid:mysql"
			}
			set(name, Text, 36, 0)
		}
	case "uuid_char":
		set("char", Text, 36, 0)
		if w.Default == "uuid:mysql" {
			w.Default = "uuid:random"
		}
	case "json", "jsonb", "bigint[]", "text[]":
		switch dst {
		case "postgres":
			set("jsonb", Text, 0, 0)
		case "mssql":
			set("", Text, -1, 0)
			if w.Default == s.special+":{}" {
				w.Default = "empty:text"
			}
		case "mysql":
			set("json", Text, 0, 0)
			if w.Default == s.special+":{}" {
				w.Default = "empty:array"
				if s.special == "jsonb" {
					w.Default = "empty:object"
				}
			}
		}
	case "":
		if s.kind == Time || s.kind == LocalTimestamp || s.kind == OffsetTimestamp {
			scale := min(s.timeScale, 6)
			if dst == "mysql" && s.kind == OffsetTimestamp {
				set("timestamp", LocalTimestamp, 0, scale)
				if w.Default == "clock:instant" {
					w.Default = "clock:now"
				}
			} else {
				set("", s.kind, 0, scale)
			}
		}
	}
}
