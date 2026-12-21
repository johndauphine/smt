//go:build smt_scratch_integration

package migration

import (
	"fmt"
	"maps"
	"regexp"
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

// The native CRM files name every CHECK. Compare each binding separately
// from the dialect's additional domain checks. The catalog prints string
// literals with single quotes, which must not count as column references.
var crmCheckToken = regexp.MustCompile(`'(?:''|[^'])*'|[a-zA-Z_][a-zA-Z0-9_]*`)

func crmCheckBindings(t Table) map[string][]string {
	bindings := map[string][]string{}
	for _, obj := range t.Objects {
		if obj.Kind != CheckObject {
			continue
		}
		name := strings.ToLower(obj.Name)
		refs := map[string]bool{}
		for _, word := range crmCheckToken.FindAllString(strings.ToLower(obj.Definition), -1) {
			if slices.Contains(t.Columns, word) {
				refs[word] = true
			}
		}
		bindings[name] = slices.Sorted(maps.Keys(refs))
	}
	return bindings
}

func crmCheckCoverage(t, u Table) error {
	want, got := crmCheckBindings(t), crmCheckBindings(u)
	for _, n := range slices.Sorted(maps.Keys(want)) {
		if len(want[n]) == 0 || !slices.Equal(want[n], got[n]) {
			return fmt.Errorf("missing or changed CHECK binding %s.%s", t.Name, n)
		}
	}
	return nil
}

// The fixture has both calendar values and instants. Accept UTC
// serialization of instants only where the receiving engine tracks them.
func crmTemporalKind(engine string, c ColumnFact) string {
	switch crmBase(c) {
	case "date":
		return "date"
	case "time":
		if strings.HasSuffix(c.NativeType, " with time zone") {
			return "offset time"
		}
		return "time"
	case "datetimeoffset":
		return "instant"
	case "timestamp":
		if engine == "mysql" || strings.HasSuffix(c.NativeType, " with time zone") {
			return "instant"
		}
	}
	return "local"
}

// The pinned sources have three clock/UUID families, plain literals and
// empty documents. Compare their catalog spellings without executing the
// defaults. The suites supply fixed times and UUIDs, so a static replacement
// would otherwise be invisible to every write.
func (r crmCapture) defaultValue(table string, c ColumnFact) string {
	v := c.Default
	// MySQL returns literal strings without SQL quoting. Only EXTRA can
	// distinguish a literal such as 'uuid()' from an expression default.
	if r.Engine == "mysql" && !slices.Contains(r.ExpressionDefaults, strings.ToLower(table)+"."+c.Name) {
		switch crmBase(c) {
		case "tinyint", "smallint", "int", "bigint", "decimal", "numeric", "double", "float":
			if validNumber(v) {
				v = canonicalNumber(v)
			}
		}
		return "literal:" + v
	}
	for strings.HasPrefix(v, "(") && strings.HasSuffix(v, ")") {
		v = v[1 : len(v)-1]
	}
	switch strings.ToLower(v) {
	case "current_timestamp", "current_timestamp(6)", "utc_timestamp(6)", "getutcdate()", "sysutcdatetime()", "sysdatetimeoffset()", "clock_timestamp()",
		"todatetimeoffset(sysutcdatetime(),'+00:00')", "clock_timestamp() at time zone 'utc'::text", "current_timestamp(6) at time zone 'utc'::text":
		return "clock"
	case "gen_random_uuid()", "newid()", "uuid()":
		return "uuid"
	case "json_object()", "'{}'::jsonb":
		return "literal:{}"
	case "json_array()", "'{}'::text[]":
		return "literal:[]"
	case "true":
		return "literal:1"
	case "false":
		return "literal:0"
	}
	v = strings.TrimSuffix(strings.TrimSuffix(v, "::character varying"), "::bpchar")
	if validNumber(v) {
		v = canonicalNumber(v)
	}
	if len(v) >= 2 && v[0] == 39 && v[len(v)-1] == 39 {
		v = v[1 : len(v)-1]
	}
	return "literal:" + v
}

func crmBoolean(c ColumnFact) bool {
	return crmBase(c) == "boolean" || crmBase(c) == "bit" || c.NativeType == "tinyint(1)"
}

func crmInteger(src, dst string, c, d ColumnFact) bool {
	if crmBoolean(c) || crmBoolean(d) {
		return crmBoolean(c) && crmBoolean(d)
	}
	from, err := numericColumnShape(src, c)
	if err != nil {
		return false
	}
	to, err := numericColumnShape(dst, d)
	if err != nil {
		return false
	}
	if from.unsigned && from.bits == 64 && c.Name == "id" && c.Identity != nil {
		// The sole unsigned BIGINT is payments.id. PostgreSQL native
		// identities have the narrower range called out in crmScope.
		return dst == "postgres" && to.bits == 64 || dst == "mssql" && to.precision == 20 && to.scale == 0
	}
	if to.bits == 0 || !from.unsigned && to.unsigned {
		return false
	}
	if from.unsigned && !to.unsigned {
		return to.bits > from.bits
	}
	return to.bits >= from.bits
}

func crmDouble(engine string, c ColumnFact) bool {
	return crmBase(c) == "double" || engine == "mssql" && crmBase(c) == "float" && c.Precision != nil && *c.Precision == 53
}

// SQL Server reports national character widths in bytes and MAX as -1.
// Legacy LOB lengths are pointer sizes. Do not treat those as capacities.
func crmWidth(c ColumnFact) int64 {
	switch crmBase(c) {
	case "text", "ntext", "longtext", "mediumtext", "image", "blob", "mediumblob", "longblob", "bytea":
		return -1
	}
	if c.Length == nil {
		return 0
	}
	n := *c.Length
	if n > 0 && (crmBase(c) == "nvarchar" || crmBase(c) == "nchar") {
		n /= 2
	}
	return n
}

func crmTextDomain(dst string, c, d ColumnFact) bool {
	if dst == "mysql" && crmBase(d) == "text" {
		return false
	} // MySQL TEXT is bounded to 64 KiB.
	switch crmBase(d) {
	case "varchar", "nvarchar", "nchar", "char", "character", "text", "longtext":
	default:
		return false
	}
	if dst == "mssql" && crmBase(d) != "nvarchar" && crmBase(d) != "nchar" {
		return false
	}
	fixed := func(x ColumnFact) bool {
		return crmBase(x) == "char" || crmBase(x) == "nchar" || strings.HasPrefix(x.NativeType, "character(")
	}
	if fixed(c) != fixed(d) {
		return false
	}
	a, b := crmWidth(c), crmWidth(d)
	if a == 0 || b == 0 {
		return false
	}
	if b == -1 {
		return a == -1 || dst == "mssql" && a > 4000 || crmBase(c) == "tinytext" && dst == "postgres"
	}
	return a == b
}

func crmStorage(src, dst string, c, d ColumnFact) error {
	if strings.HasSuffix(d.NativeType, "[]") && d.NativeType != "bigint[]" && d.NativeType != "text[]" {
		return fmt.Errorf("unsupported array type")
	}
	if crmTemporal(c) || crmTemporal(d) {
		if !crmTemporal(c) || !crmTemporal(d) || crmTemporalKind(src, c) != crmTemporalKind(dst, d) {
			return fmt.Errorf("temporal domain")
		}
		if crmBase(c) == "date" {
			return nil
		}
		var expected int64
		switch {
		case c.TimeScale != nil:
			expected = *c.TimeScale
		case src == "mssql" && crmBase(c) == "datetime":
			expected = 3
		case src == "mssql" && crmBase(c) == "smalldatetime":
			expected = 0
		default:
			return fmt.Errorf("unknown source time precision")
		}
		if src == "mssql" {
			expected = min(expected, 6)
		}
		if d.TimeScale == nil || *d.TimeScale != expected {
			return fmt.Errorf("timestamp precision")
		}
		return nil
	}
	if crmBinary(c) || crmBinary(d) {
		if !crmBinary(c) || !crmBinary(d) {
			return fmt.Errorf("binary domain")
		}
		if dst == "mysql" && crmWidth(c) == -1 && crmBase(d) != "longblob" {
			return fmt.Errorf("shortened binary LOB")
		}
		if dst != "postgres" && (crmWidth(c) != crmWidth(d) || (crmBase(c) == "binary") != (crmBase(d) == "binary")) {
			return fmt.Errorf("binary domain or length")
		}
		return nil
	}
	if c.Name == "employee_uuid" || c.Name == "external_id" {
		if dst == "postgres" && crmBase(d) == "uuid" || dst == "mssql" && crmBase(d) == "uniqueidentifier" || dst == "mysql" && d.NativeType == "char(36)" {
			return nil
		}
		return fmt.Errorf("UUID domain")
	}
	switch crmBase(c) {
	case "int", "integer", "bigint", "smallint", "tinyint", "boolean", "bit":
		if !crmInteger(src, dst, c, d) {
			return fmt.Errorf("integer or boolean domain")
		}
	case "float", "real", "double":
		if c.Unsigned != d.Unsigned || !slices.Contains([]string{"float", "real", "double"}, crmBase(d)) || crmDouble(src, c) != crmDouble(dst, d) {
			return fmt.Errorf("floating point precision")
		}
	case "decimal", "numeric", "money", "smallmoney":
		if crmBase(d) != "numeric" && crmBase(d) != "decimal" || c.Scale == nil || d.Scale == nil || c.Precision == nil || d.Precision == nil || *c.Precision != *d.Precision || *c.Scale != *d.Scale || c.Unsigned != d.Unsigned {
			return fmt.Errorf("numeric precision or scale")
		}
	case "json", "jsonb", "text[]", "bigint[]", "set":
		if dst == "mssql" && crmBase(d) == "nvarchar" && crmWidth(d) == -1 || dst == "mysql" && crmBase(d) == "json" || dst == "postgres" && (crmBase(c) == "set" && crmBase(d) == "text[]" || crmBase(c) == "json" && crmBase(d) == "jsonb") {
			return nil
		}
		return fmt.Errorf("document or collection domain")
	case "char", "nchar", "character", "varchar", "nvarchar", "text", "ntext", "tinytext", "mediumtext", "longtext", "enum":
		if !crmTextDomain(dst, c, d) {
			return fmt.Errorf("text domain or width")
		}
	default:
		return fmt.Errorf("unexpected CRM type")
	}
	return nil
}

func crmColumnShape(a, b crmCapture, table string, c, d ColumnFact) error {
	src, dst := a.Engine, b.Engine
	if c.Ordinal != d.Ordinal || c.Name != d.Name {
		return fmt.Errorf("column binding")
	}
	if c.HasDefault && a.defaultValue(table, c) != b.defaultValue(table, d) {
		return fmt.Errorf("default value or generator")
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
	return crmStorage(src, dst, c, d)
}

func crmShape(a, b crmCapture) error {
	if len(a.Tables) != 15 || len(b.Tables) != 15 || a.Columns != b.Columns || a.PrimaryKeys != 15 || b.PrimaryKeys != 15 || a.ForeignKeys != 22 || b.ForeignKeys != 22 || a.Identities != 13 || b.Identities != 13 {
		return fmt.Errorf("incomplete CRM catalog")
	}
	native := a.Engine == b.Engine
	if native && !slices.Equal(a.ExpressionDefaults, b.ExpressionDefaults) {
		return fmt.Errorf("changed default expression bindings")
	}
	if (native || a.Engine != "mysql") && !slices.Equal(a.AutoUpdates, b.AutoUpdates) {
		return fmt.Errorf("unexpected ON UPDATE clauses")
	}
	for i, t := range a.Tables {
		u := b.Tables[i]
		if !strings.EqualFold(t.Name, u.Name) || !slices.Equal(t.Columns, u.Columns) || len(t.ColumnFacts) != len(t.Columns) || len(u.ColumnFacts) != len(t.Columns) {
			return fmt.Errorf("table binding %s", t.Name)
		}
		for j, c := range t.ColumnFacts {
			if err := crmColumnShape(a, b, t.Name, c, u.ColumnFacts[j]); err != nil {
				return fmt.Errorf("%s.%s: %w", t.Name, c.Name, err)
			}
		}
		if err := crmCheckCoverage(t, u); err != nil {
			return err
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

func testFullCRMMySQLExtras(t *testing.T) {
	clock, uuid, usd := "CURRENT_TIMESTAMP", "uuid()", "USD"
	cols := []ColumnFact{
		{Name: "id", Identity: &IdentityFact{}},
		{Name: "created", NativeType: "timestamp", TimeScale: pointer(0), HasDefault: true, Default: clock},
		{Name: "updated", NativeType: "timestamp", TimeScale: pointer(0), HasDefault: true, Default: clock, OnUpdateClock: true},
		{Name: "token", NativeType: "char(36)", HasDefault: true, Default: uuid},
		{Name: "currency", NativeType: "char(3)", HasDefault: true, Default: "'USD'"},
		{Name: "label", Computed: "x", StoredComputed: true},
		{Name: "amount", Computed: "x"},
	}
	newCapture := func() crmCapture {
		return crmCapture{Engine: "mysql", Columns: len(cols), Tables: []Table{{Name: "items", ColumnFacts: slices.Clone(cols)}}}
	}
	extras := map[[2]string]crmMySQLExtra{
		{"items", "id"}:       {extra: "auto_increment"},
		{"items", "created"}:  {extra: "DEFAULT_GENERATED", raw: &clock},
		{"items", "updated"}:  {extra: "DEFAULT_GENERATED on update CURRENT_TIMESTAMP", raw: &clock},
		{"items", "token"}:    {extra: "DEFAULT_GENERATED", raw: &uuid},
		{"items", "currency"}: {raw: &usd, quoted: "'USD'"},
		{"items", "label"}:    {extra: "STORED GENERATED"},
		{"items", "amount"}:   {extra: "VIRTUAL GENERATED"},
	}
	r := newCapture()
	if err := r.checkMySQLExtras(extras); err != nil || !slices.Equal(r.AutoUpdates, []string{"items.updated"}) ||
		!slices.Equal(r.ExpressionDefaults, []string{"items.created", "items.updated", "items.token"}) ||
		r.defaultValue("items", r.Tables[0].ColumnFacts[4]) != "literal:USD" {
		t.Fatalf("lost MySQL column features: %v %+v", err, r)
	}
	for column, replacement := range map[string]crmMySQLExtra{
		"id":       {extra: "auto_increment INVISIBLE"},
		"created":  {extra: "DEFAULT_GENERATED on update CURRENT_TIMESTAMP", raw: &clock},
		"updated":  {extra: "DEFAULT_GENERATED", raw: &clock},
		"token":    {raw: &uuid, quoted: "'uuid()'"},
		"currency": {extra: "DEFAULT_GENERATED", raw: &usd},
		"amount":   {extra: "STORED GENERATED"},
	} {
		bad := maps.Clone(extras)
		bad[[2]string{"items", column}] = replacement
		r := newCapture()
		if r.checkMySQLExtras(bad) == nil {
			t.Errorf("accepted changed metadata for %s", column)
		}
	}
	delete(extras, [2]string{"items", "updated"})
	r = newCapture()
	if r.checkMySQLExtras(extras) == nil {
		t.Fatal("missing update clock accepted")
	}
}

func TestFullCRMDefaultKinds(t *testing.T) {
	t.Run("MySQL catalog extras", testFullCRMMySQLExtras)
	pg := crmCapture{Engine: "postgres"}
	expr := crmCapture{Engine: "mysql", ExpressionDefaults: []string{"employees.employee_uuid"}}
	literal := crmCapture{Engine: "mysql"}
	id := ColumnFact{Name: "employee_uuid", NativeType: "char(36)", HasDefault: true, Default: "uuid()"}
	src := ColumnFact{Name: "employee_uuid", NativeType: "uuid", HasDefault: true, Default: "gen_random_uuid()"}
	if err := crmColumnShape(pg, expr, "employees", src, id); err != nil {
		t.Fatal(err)
	}
	if crmColumnShape(pg, literal, "employees", src, id) == nil || crmColumnShape(expr, literal, "employees", id, id) == nil {
		t.Fatal("UUID literal masqueraded as expression")
	}
	for _, v := range []string{"(pending)", "'USD'", "001.0", "true", "uuid()"} {
		c := ColumnFact{Name: "status", NativeType: "varchar(20)", HasDefault: true, Default: v}
		if got := expr.defaultValue("employees", c); got != "literal:"+v {
			t.Errorf("altered literal %q: %q", v, got)
		}
	}
}

func TestFullCRMDomains(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	for _, tc := range []struct {
		name, src, dst string
		from, to       ColumnFact
	}{
		{"integer into bit", "postgres", "mssql", ColumnFact{NativeType: "integer"}, ColumnFact{NativeType: "bit"}},
		{"lost sign", "postgres", "mysql", ColumnFact{NativeType: "integer"}, ColumnFact{NativeType: "int unsigned", Unsigned: true}},
		{"unsigned double", "postgres", "mysql", ColumnFact{NativeType: "double precision"}, ColumnFact{NativeType: "double unsigned", Unsigned: true}},
		{"array into scalar slot", "mysql", "postgres", ColumnFact{NativeType: "double"}, ColumnFact{NativeType: "double precision[]"}},
		{"literal containing parentheses", "postgres", "mysql", ColumnFact{NativeType: "character varying(20)", Length: n(20), HasDefault: true, Default: "'pending'::character varying"}, ColumnFact{NativeType: "varchar(20)", Length: n(20), HasDefault: true, Default: "(pending)"}},
		{"narrow float", "postgres", "mssql", ColumnFact{NativeType: "double precision"}, ColumnFact{NativeType: "real"}},
		{"Unicode width in bytes", "postgres", "mssql", ColumnFact{NativeType: "character varying(100)", Length: n(100)}, ColumnFact{NativeType: "nvarchar", Length: n(100)}},
		{"text into number", "postgres", "mysql", ColumnFact{NativeType: "text"}, ColumnFact{NativeType: "int"}},
		{"LOB into bounded text", "postgres", "mssql", ColumnFact{NativeType: "text"}, ColumnFact{NativeType: "nvarchar", Length: n(40)}},
		{"short binary", "mssql", "mysql", ColumnFact{NativeType: "binary", Length: n(16)}, ColumnFact{NativeType: "binary(8)", Length: n(8)}},
		{"lost zero time scale", "postgres", "mysql", ColumnFact{NativeType: "time(0) without time zone", TimeScale: n(0)}, ColumnFact{NativeType: "time(6)", TimeScale: n(6)}},
		{"lost clock default", "postgres", "mysql", ColumnFact{NativeType: "timestamp with time zone", TimeScale: n(6), HasDefault: true, Default: "CURRENT_TIMESTAMP"}, ColumnFact{NativeType: "timestamp(6)", TimeScale: n(6), HasDefault: true, Default: "2020-01-01 00:00:00"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if crmColumnShape(crmCapture{Engine: tc.src}, crmCapture{Engine: tc.dst}, "items", tc.from, tc.to) == nil {
				t.Error("accepted incompatible column")
			}
		})
	}
}
func TestFullCRMCheckBindings(t *testing.T) {
	src := Table{Name: "products", Columns: []string{"price", "qty"}, Objects: []CatalogObject{{Name: "CK_price", Kind: CheckObject, Definition: "([price] >= 0)"}}}
	dst := Table{Name: "products", Columns: src.Columns, Objects: []CatalogObject{{Name: "ck_price", Kind: CheckObject, Definition: "CHECK ((price >= 0))"}, {Name: "ck_other", Kind: CheckObject, Definition: "CHECK (qty > 0)"}}}
	if err := crmCheckCoverage(src, dst); err != nil {
		t.Fatal(err)
	}
	dst.Objects[0].Definition = "CHECK (qty > 0 AND 'price' = 'price')"
	if crmCheckCoverage(src, dst) == nil {
		t.Error("accepted check bound to different column")
	}
	dst.Objects = dst.Objects[1:]
	if crmCheckCoverage(src, dst) == nil {
		t.Error("accepted unrelated replacement check")
	}
}
func TestFullCRMShape(t *testing.T) {
	ts := ColumnFact{Name: "created_at", NativeType: "timestamp with time zone"}
	badTime := ts
	badTime.NativeType = "datetime(6)"
	if crmColumnShape(crmCapture{Engine: "postgres"}, crmCapture{Engine: "mysql"}, "items", ts, badTime) == nil {
		t.Error("lost instant semantics")
	}
	p, s, loss := int64(34), int64(11), int64(8)
	c := ColumnFact{Name: "line_total", NativeType: "decimal", Precision: &p, Scale: &s, Computed: "product", StoredComputed: true}
	d := c
	d.Scale = &loss
	if crmColumnShape(crmCapture{Engine: "mssql"}, crmCapture{Engine: "postgres"}, "items", c, d) == nil {
		t.Error("silently lost decimal scale")
	}
	d = c
	d.Default = "(sysutcdatetime())"
	if crmColumnShape(crmCapture{Engine: "mssql"}, crmCapture{Engine: "mssql"}, "items", c, d) == nil {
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
