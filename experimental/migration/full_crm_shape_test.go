//go:build smt_scratch_integration

package migration

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// Native names for unnamed constraints may change on every creation.
// Compare ordered key bindings and actions, ignoring the physical namespace
// only after crmInspect has confirmed that every reference is slot-local.
func crmObjects(t Table, native, indexes bool) ([]string, int) {
	var bindings []string
	checks := 0
	for _, o := range t.Objects {
		if o.Kind == CheckObject {
			checks++
			if !native {
				continue
			}
		}
		if !indexes && o.Kind == IndexObject {
			continue
		}
		o.Name, o.RefSchema = "", ""
		o.RefTable = strings.ToLower(o.RefTable)
		if !native {
			o.Definition = "" // e.g. SQL Server clustering
			if o.OnUpdate == "RESTRICT" {
				o.OnUpdate = "NO ACTION"
			}
			if o.OnDelete == "RESTRICT" {
				o.OnDelete = "NO ACTION"
			}
		}
		bindings = append(bindings, jsonDigest(o))
	}
	slices.Sort(bindings)
	return bindings, checks
}

// The fixture has both calendar values and instants. Accept UTC
// serialization of instants only where the receiving engine tracks them.
func crmTemporalKind(engine string, c ColumnFact) string {
	switch crmBase(c) {
	case "date", "time":
		return crmBase(c)
	case "datetimeoffset":
		return "instant"
	case "timestamp":
		if engine == "mysql" || strings.HasSuffix(c.NativeType, " with time zone") {
			return "instant"
		}
	}
	return "local"
}

func crmColumnShape(src, dst string, c, d ColumnFact) error {
	if c.Ordinal != d.Ordinal || c.Name != d.Name {
		return fmt.Errorf("column binding")
	}
	if src == dst {
		if jsonDigest(c) != jsonDigest(d) {
			return fmt.Errorf("native declaration")
		}
		return nil
	}
	if c.HasDefault != d.HasDefault || (c.Identity == nil) != (d.Identity == nil) || (c.Computed == "") != (d.Computed == "") {
		return fmt.Errorf("default, identity or expression presence")
	}
	if c.Nullable != d.Nullable && !(src == "postgres" && dst == "mssql" && c.Name == "full_name" && c.Computed != "" && c.Nullable && !d.Nullable) {
		return fmt.Errorf("nullability")
	}
	if c.StoredComputed != d.StoredComputed && !(src == "mysql" && c.Name == "margin" && c.Computed != "" && !c.StoredComputed && d.StoredComputed) {
		return fmt.Errorf("computed storage")
	}
	switch crmBase(c) {
	case "int", "integer", "bigint", "smallint", "tinyint", "boolean", "bit":
		if !slices.Contains([]string{"int", "integer", "bigint", "smallint", "tinyint", "boolean", "bit", "decimal", "numeric"}, crmBase(d)) {
			return fmt.Errorf("integer domain")
		}
		if c.Unsigned && crmBase(c) == "int" && crmBase(d) != "bigint" {
			return fmt.Errorf("unsigned integer range")
		}
	case "float", "real", "double":
		if !slices.Contains([]string{"float", "real", "double"}, crmBase(d)) {
			return fmt.Errorf("floating point domain")
		}
	case "decimal", "numeric", "money", "smallmoney":
		if crmBase(d) != "numeric" && crmBase(d) != "decimal" || c.Scale == nil || d.Scale == nil || c.Precision == nil || d.Precision == nil || *c.Precision != *d.Precision || *c.Scale != *d.Scale {
			return fmt.Errorf("numeric precision or scale")
		}
	}
	if crmTemporal(c) || crmTemporal(d) {
		if !crmTemporal(c) {
			return fmt.Errorf("unexpected temporal column")
		}
		if !crmTemporal(d) || crmTemporalKind(src, c) != crmTemporalKind(dst, d) {
			return fmt.Errorf("temporal domain")
		}
		if c.TimeScale != nil && *c.TimeScale > 0 {
			expected := *c.TimeScale
			if src == "mssql" {
				expected = min(expected, 6)
			}
			if d.TimeScale == nil || *d.TimeScale != expected {
				return fmt.Errorf("timestamp precision")
			}
		}
	}
	if crmBinary(c) != crmBinary(d) {
		return fmt.Errorf("binary domain")
	}
	return nil
}

func crmShape(a, b crmCapture) error {
	if len(a.Tables) != 15 || len(b.Tables) != 15 || a.Columns != b.Columns || a.PrimaryKeys != 15 || b.PrimaryKeys != 15 || a.ForeignKeys != 22 || b.ForeignKeys != 22 || a.Identities != 13 || b.Identities != 13 {
		return fmt.Errorf("incomplete CRM catalog")
	}
	native := a.Engine == b.Engine
	if (native || a.Engine != "mysql") && !slices.Equal(a.AutoUpdates, b.AutoUpdates) {
		return fmt.Errorf("unexpected ON UPDATE clauses")
	}
	for i, t := range a.Tables {
		u := b.Tables[i]
		if !strings.EqualFold(t.Name, u.Name) || !slices.Equal(t.Columns, u.Columns) || len(t.ColumnFacts) != len(t.Columns) || len(u.ColumnFacts) != len(t.Columns) {
			return fmt.Errorf("table binding %s", t.Name)
		}
		for j, c := range t.ColumnFacts {
			if err := crmColumnShape(a.Engine, b.Engine, c, u.ColumnFacts[j]); err != nil {
				return fmt.Errorf("%s.%s: %w", t.Name, c.Name, err)
			}
		}
		// InnoDB creates supporting indexes for foreign keys implicitly.
		indexes := native || b.Engine != "mysql"
		keys, checks := crmObjects(t, native, indexes)
		actual, n := crmObjects(u, native, indexes)
		if !slices.Equal(keys, actual) || n < checks {
			return fmt.Errorf("key, index or constraint mismatch on %s", t.Name)
		}
	}
	return nil
}

// Retain known non-portable behavior alongside the scoped write verdict.
func crmScope(t *testing.T, src, dst crmCapture) {
	t.Helper()
	if src.Engine == dst.Engine {
		return
	}
	if src.Engine == "mssql" {
		t.Log("Scope: time precision capped at six digits on target, offsets tested in UTC only")
	}
	if dst.Engine == "mysql" {
		t.Log("Scope: UTC instants restricted to MySQL TIMESTAMP range")
	}
	if src.Engine == "mysql" {
		t.Logf("Scope: explicit timestamp assignments only, automatic updates unavailable for %v, margin computed as stored", src.AutoUpdates)
		if dst.Engine == "postgres" {
			t.Log("Scope: payments.id restricted to signed bigint identity range")
		}
	}
	if src.Engine == "postgres" && dst.Engine == "mssql" {
		t.Log("Scope: SQL Server infers non-null full_name from required names")
	}
}

func TestFullCRMShape(t *testing.T) {
	ts := ColumnFact{Name: "created_at", NativeType: "timestamp with time zone"}
	badTime := ts
	badTime.NativeType = "datetime(6)"
	if crmColumnShape("postgres", "mysql", ts, badTime) == nil {
		t.Error("lost instant semantics")
	}
	p, s, loss := int64(34), int64(11), int64(8)
	c := ColumnFact{Name: "line_total", NativeType: "decimal", Precision: &p, Scale: &s, Computed: "product", StoredComputed: true}
	d := c
	d.Scale = &loss
	if crmColumnShape("mssql", "postgres", c, d) == nil {
		t.Error("silently lost decimal scale")
	}
	d = c
	d.Default = "(sysutcdatetime())"
	if crmColumnShape("mssql", "mssql", c, d) == nil {
		t.Error("changed native default")
	}
	x := Table{Objects: []CatalogObject{{Kind: ForeignObject, Columns: []string{"customer_id"}, RefTable: "Customers", RefColumns: []string{"id"}, OnDelete: "CASCADE"}}}
	original, _ := crmObjects(x, false, true)
	x.Objects[0].OnDelete = "SET NULL"
	changed, _ := crmObjects(x, false, true)
	if slices.Equal(original, changed) {
		t.Error("lost foreign key action")
	}
	x.Objects[0].OnDelete = "CASCADE"
	x.Objects[0].Columns = []string{"employee_id"}
	changed, _ = crmObjects(x, false, true)
	if slices.Equal(original, changed) {
		t.Error("foreign key moved to different column")
	}
}
