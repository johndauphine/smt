package migration

import (
	"strings"
	"testing"
)

func expandedLedger(engine string) Catalog {
	c := commerceCatalog(engine, "lab")
	id := ColumnFact{Name: "id", NativeType: "int", Precision: pointer(10), Scale: pointer(0)}
	amount := ColumnFact{Name: "amount", NativeType: "decimal", Precision: pointer(10), Scale: pointer(2)}
	qty := ColumnFact{Name: "qty", NativeType: "int", Precision: pointer(10), Scale: pointer(0)}
	total := ColumnFact{Name: "total", NativeType: "decimal", Precision: pointer(21), Scale: pointer(2), Nullable: true, Computed: "qty * amount", StoredComputed: true}
	pk := "pk_ledger"
	var extra []ColumnFact
	switch engine {
	case "mssql":
		id.Identity = &IdentityFact{Mode: "identity", Seed: "41", Increment: "3"}
		extra = []ColumnFact{
			{Name: "token", NativeType: "uniqueidentifier", HasDefault: true, Default: "(newid())"},
			{Name: "created", NativeType: "datetimeoffset", TimeScale: pointer(7), HasDefault: true, Default: "(sysdatetimeoffset())"},
			{Name: "modified", NativeType: "datetime2", TimeScale: pointer(7), HasDefault: true, Default: "(getutcdate())"},
			{Name: "stamp", NativeType: "time", TimeScale: pointer(7)},
			{Name: "payload", NativeType: "varbinary", Length: pointer(50)},
			{Name: "hashval", NativeType: "binary", Length: pointer(16)},
			{Name: "priority", NativeType: "tinyint", Unsigned: true, Precision: pointer(3), Scale: pointer(0)},
			{Name: "legacy_price", NativeType: "money", Length: pointer(8), Precision: pointer(19), Scale: pointer(4)},
			{Name: "legacy_small", NativeType: "smallmoney", Length: pointer(4), Precision: pointer(10), Scale: pointer(4)},
			{Name: "legacy_date", NativeType: "datetime", Length: pointer(8), Precision: pointer(23), Scale: pointer(3)},
			{Name: "legacy_short", NativeType: "smalldatetime", Length: pointer(4), Precision: pointer(16), Scale: pointer(0)},
			{Name: "legacy_text", NativeType: "text", Length: pointer(16), Precision: pointer(0), Scale: pointer(0), Collation: "SQL_Latin1_General_CP1_CI_AS"},
			{Name: "legacy_ntext", NativeType: "ntext", Length: pointer(16), Precision: pointer(0), Scale: pointer(0), Collation: "SQL_Latin1_General_CP1_CI_AS"},
			{Name: "legacy_image", NativeType: "image", Length: pointer(16), Precision: pointer(0), Scale: pointer(0)},
		}
	case "mysql":
		pk = "PRIMARY"
		id.Identity = &IdentityFact{Mode: "by_default", Seed: "1", Increment: "1"}
		amount.NativeType, total.NativeType = "decimal(10,2)", "decimal(21,2)"
		extra = []ColumnFact{
			{Name: "created", NativeType: "timestamp", TimeScale: pointer(0), HasDefault: true, Default: "CURRENT_TIMESTAMP", OnUpdateClock: true},
			{Name: "stamp", NativeType: "time(3)", TimeScale: pointer(3)},
			{Name: "attrs", NativeType: "json"},
			{Name: "payload", NativeType: "varbinary(255)", Length: pointer(255)},
			{Name: "hashval", NativeType: "binary(16)", Length: pointer(16)},
			{Name: "attachment", NativeType: "mediumblob"},
		}
	case "postgres":
		id.NativeType, qty.NativeType = "integer", "integer"
		total.Computed = "(qty)::numeric * amount"
		id.Identity = &IdentityFact{Mode: "always", Seed: "41", Increment: "3", Min: "1", Max: "9000", Cache: "4"}
		amount.NativeType, total.NativeType = "numeric(10,2)", "numeric(21,2)"
		extra = []ColumnFact{
			{Name: "token", NativeType: "uuid", HasDefault: true, Default: "gen_random_uuid()"},
			{Name: "created", NativeType: "timestamp with time zone", TimeScale: pointer(6), HasDefault: true, Default: "CURRENT_TIMESTAMP"},
			{Name: "attrs", NativeType: "jsonb", HasDefault: true, Default: "'{}'::jsonb"},
			{Name: "tags", NativeType: "text[]", Collation: "other:default", HasDefault: true, Default: "'{}'::text[]"},
			{Name: "linked", NativeType: "bigint[]"},
		}
	}
	code := ColumnFact{Name: "currency", Length: pointer(3), HasDefault: true}
	switch engine {
	case "mssql":
		code.NativeType, code.Collation, code.Default = "char", "SQL_Latin1_General_CP1_CI_AS", "('USD')"
	case "mysql":
		code.NativeType, code.Collation, code.Default = "char(3)", "utf8mb4_unicode_ci", "'USD'"
	case "postgres":
		code.NativeType, code.Collation, code.Default = "character(3)", "other:default", "'USD'::bpchar"
	}
	extra = append(extra, code)
	approx := ColumnFact{Name: "ratio", NativeType: "real", Precision: pointer(24)}
	if engine == "mysql" {
		approx.NativeType, approx.Precision = "float", pointer(12)
		extra = append(extra, ColumnFact{Name: "status", NativeType: "enum('draft','sent')", Length: pointer(5), Collation: "utf8mb4_unicode_ci", HasDefault: true, Default: "'draft'"},
			ColumnFact{Name: "groupset", NativeType: "set('staff','admin')", Length: pointer(11), Collation: "utf8mb4_unicode_ci", Nullable: true})
	}
	extra = append(extra, approx)
	if engine != "mssql" {
		part := ColumnFact{Name: "given", NativeType: "text", Collation: "other:default"}
		if engine == "mysql" {
			part.NativeType, part.Collation, part.Length = "varchar(20)", "utf8mb4_unicode_ci", pointer(20)
		}
		last := part
		last.Name = "family"
		full := part
		full.Name, full.Nullable, full.StoredComputed = "full_label", true, true
		full.Computed = "((given || ' '::text) || family)"
		if engine == "mysql" {
			full.NativeType, full.Length, full.Computed = "varchar(41)", pointer(41), "concat(`given`,_latin1\\' \\',`family`)"
		}
		extra = append(extra, part, last, full)
	}
	table := Table{Name: "ledger", ColumnFacts: append([]ColumnFact{id, amount, qty, total}, extra...), Objects: []CatalogObject{{Kind: PrimaryObject, Name: pk, Columns: []string{"id"}, Enabled: true, Trusted: true}}}
	if engine == "mssql" {
		table.Objects[0].Definition = "CLUSTERED"
	}
	for i := range table.ColumnFacts {
		table.ColumnFacts[i].Ordinal = i + 1
	}
	c.Tables = []Table{normalizeTable(table)}
	c.Description = describeCatalog(c)
	return c
}

func TestExpandedHybridLedger(t *testing.T) {
	for engine, want := range map[string][]string{
		"postgres": {"GENERATED ALWAYS AS IDENTITY", "START WITH 41 INCREMENT BY 3 MINVALUE 1 MAXVALUE 9000 CACHE 4", "GENERATED ALWAYS AS (", "STORED", "gen_random_uuid()", "CURRENT_TIMESTAMP", "jsonb", "text[]", "bigint[]"},
		"mssql":    {"IDENTITY(41,3)", "PERSISTED", "NEWID()", "SYSDATETIMEOFFSET()", "datetimeoffset(7)", "datetime2(7)", "time(7)", "varbinary(50)", "binary(16)", "tinyint"},
		"mysql":    {"AUTO_INCREMENT", "STORED", "timestamp", "CURRENT_TIMESTAMP", "time(3)", "json", "mediumblob", "binary(16)", "varbinary(255)"},
	} {
		t.Run(engine, func(t *testing.T) {
			c := expandedLedger(engine)
			if gaps := assessFacts(c); len(gaps) != 0 {
				t.Fatal(gaps)
			}
			if len(typedDefaultGaps(c)) == 0 {
				t.Fatal("whole script was allowed to claim expanded columns")
			}
			desc, err := hybridDescription(c)
			if err != nil || !strings.Contains(desc, " * ") {
				t.Fatalf("model description %v: %s", err, desc)
			}
			prof := c.Profile
			prof.Namespace = ""
			names, err := FreezeNames(c, prof, nil)
			if err != nil {
				t.Fatal(err)
			}
			statements, _, err := renderSourceStatements(c, names, true)
			if err != nil {
				t.Fatal(err)
			}
			program, err := renderHybridProgram(c, prof, map[string]string{})
			if err != nil {
				t.Fatal(err)
			}
			if len(program.gaps) != 0 || program.skeleton {
				t.Fatal("expected deterministic composition")
			}
			for _, sql := range []string{statements[0].sql, program.script()} {
				for _, needle := range want {
					if !strings.Contains(strings.ToLower(sql), strings.ToLower(needle)) {
						t.Errorf("missing %s in %s", needle, sql)
					}
				}
			}
			same, err := compareScratchCatalog(c, c, names, false, nil)
			if err != nil || same.Fidelity != FidelityPass {
				t.Fatalf("identical: %+v %v", same, err)
			}
			for _, change := range []func(*Table){
				func(tab *Table) { tab.ColumnFacts[3].Computed = "qty + amount" },
				func(tab *Table) { tab.ColumnFacts[3].StoredComputed = false },
				func(tab *Table) { tab.ColumnFacts[0].Identity.Increment = "2" },
				func(tab *Table) { tab.ColumnFacts[4].HasDefault = false; tab.ColumnFacts[4].Default = "" },
			} {
				actual := cloneCatalog(c)
				change(&actual.Tables[0])
				actual.Description = describeCatalog(actual)
				build, err := compareScratchCatalog(c, actual, names, false, nil)
				if err == nil && build.Fidelity == FidelityPass {
					t.Fatal("changed catalog passed read-back")
				}
			}
		})
	}
}

func TestGeneratedExpressions(t *testing.T) {
	for _, engine := range []string{"postgres", "mssql", "mysql"} {
		c := expandedLedger(engine)
		table := c.Tables[0]
		total := table.ColumnFacts[3]
		for _, raw := range []string{"qty * (amount - 1)", "CASE WHEN (qty IS NULL OR qty = 0) THEN NULL ELSE (amount - qty) / qty END"} {
			total.Computed = raw
			g, err := generatedExpression(engine, table, total)
			if err != nil {
				t.Fatal(err)
			}
			quote := dialectFor(engine).QuoteIdentifier
			total.Computed = g.SQL(quote)
			back, err := generatedExpression(engine, table, total)
			if err != nil || back.SQL(quote) != total.Computed {
				t.Fatalf("unstable: %s %v", raw, err)
			}
		}
		for _, raw := range []string{"total+1", "qty + missing", "amount + created", "qty; SELECT 1", "qty + random()", "qty + (SELECT 1)", "qty::numeric(4,1)", "qty::int", "qty + COALESCE(amount, 1)", "1", "CASE WHEN qty=0 THEN NULL ELSE qty END;", "qty/*test*/+1", strings.Repeat("qty+", 300) + "1"} {
			total.Computed = raw
			if _, err := generatedExpression(engine, table, total); err == nil {
				t.Errorf("%s admitted %q", engine, raw)
			}
		}
	}
}

func TestExpandedBindings(t *testing.T) {
	for _, tc := range []struct {
		engine, name, good, bad string
	}{
		{"postgres", "token", "d0db5319-8af5-43ee-9802-a254e72f5547", "notauuid"},
		{"postgres", "attrs", `{"nested":[1,2]}`, "{missing}"},
		{"postgres", "tags", "{one,two}", "{one,NULL}"},
		{"postgres", "linked", "{-1,9223372036854775807}", "{9223372036854775808}"},
		{"postgres", "currency", "USD", "USD "},
		{"postgres", "created", "2024-01-01T00:00:00.123456Z", "2024-01-01T00:00:00.1234567Z"},
		{"mssql", "created", "2024-01-01T00:00:00.1234567Z", "2024-01-01T00:00:00.12345678Z"},
		{"mssql", "stamp", "00:00:00.1234567", "00:00:00.12345678"},
		{"mssql", "payload", "00ff", strings.Repeat("01", 51)},
		{"mysql", "hashval", strings.Repeat("ab", 16), "ab"},
		{"mysql", "status", "draft", "DRAFT"},
		{"mysql", "groupset", "staff,admin", "admin,staff"},
		{"mysql", "attrs", `{"hello":42}`, "NULL"},
		{"mysql", "full_label", "john doe", "john  doe"},
	} {
		table := expandedLedger(tc.engine).Tables[0]
		col, found := columnFact(table, tc.name)
		shape, ok := columnTypedShape(tc.engine, col)
		if !found || !ok || !typedValueFits(shape, Value{Kind: shape.kind, Text: tc.good}) || typedValueFits(shape, Value{Kind: shape.kind, Text: tc.bad}) {
			t.Errorf("%s %s: %v", tc.engine, tc.name, shape)
		}
	}
	v, ok := typedObservation(OffsetTimestamp, "2024-01-01 00:00:00.1234567")
	if !ok || v.Text != "2024-01-01T00:00:00.1234567Z" {
		t.Fatal("lost seventh fractional digit")
	}
	money, ok := typedObservation(Number, []byte("922337203685477.5807"))
	if !ok || money.Text != "922337203685477.5807" {
		t.Fatal("money passed through floating point")
	}
	for _, raw := range []any{"NaN", "Infinity", []byte("NaN"), []byte("1e4096")} {
		if _, ok := typedObservation(Number, raw); ok {
			t.Errorf("admitted unverified number %v", raw)
		}
	}
}

func TestExpandedWriteContract(t *testing.T) {
	c := expandedLedger("postgres")
	values := map[string]Value{"amount": {Kind: Number, Text: "2"}, "qty": {Kind: Number, Text: "1"}}
	test := Case{ID: "probe", Steps: []Action{{Op: Insert, Table: "ledger", Values: values}}}
	valid := func() bool { return validProgram(test, c, []Operation{Insert}, false) }
	if valid() {
		t.Fatal("unchecked random UUID would mask an insert difference")
	}
	values["token"] = Value{Kind: Text, Text: "d0db5319-8af5-43ee-9802-a254e72f5547"}
	if !valid() {
		t.Fatal("explicit UUID refused")
	}
	for _, name := range []string{"total", "full_label"} {
		values[name] = Value{Kind: Null}
		if valid() {
			t.Errorf("write to computed column %q", name)
		}
		delete(values, name)
	}
	for _, field := range []string{"attrs", "linked", "tags", "token"} {
		col, _ := columnFact(c.Tables[0], field)
		shape, _ := columnTypedShape(c.Engine, col)
		if got := shape.postgresBind("$1"); got != "CAST(CAST($1 AS pg_catalog.text) AS "+shape.special+")" {
			t.Fatal(got)
		}
	}
	for _, target := range []string{"mysql", "mssql"} {
		if typedPairAllowed(c, target) {
			t.Errorf("array semantics silently changed on %s", target)
		}
	}
}

func TestExpandedCatalogRefusals(t *testing.T) {
	for _, engine := range []string{"mssql", "mysql", "postgres"} {
		c := expandedLedger(engine)
		table := c.Tables[0]
		for _, change := range []func(*IdentityFact){
			func(id *IdentityFact) { id.Seed = "0); DROP TABLE ledger;--" },
			func(id *IdentityFact) { id.Increment = "0" },
			func(id *IdentityFact) { id.Increment = "9223372036854775808" },
			func(id *IdentityFact) { id.Cycle = true },
			func(id *IdentityFact) { id.Mode = "unknown" },
		} {
			copy := cloneCatalog(c)
			change(copy.Tables[0].ColumnFacts[0].Identity)
			if _, err := hybridAdmission(copy); err == nil {
				t.Errorf("invalid %s identity accepted", engine)
			}
		}
		if engine == "mssql" {
			continue
		}
		result, _ := columnFact(table, "full_label")
		for _, bad := range []string{"given || '-' || family", "concat(given, ' ', id)", "concat(given, ' ', full_label)", "concat(given,' ',family);", "given || ' '::int || family"} {
			result.Computed = bad
			if _, err := generatedExpression(engine, table, result); err == nil {
				t.Errorf("generated text %q accepted", bad)
			}
		}
	}
	for _, raw := range []string{"enum('draft','draft')", "enum('DRAFT')", "enum('draft','no;')", "set('staff','admin') DEFAULT 'staff'", "set('staff\\','admin')"} {
		if _, ok := mysqlMembers(ColumnFact{NativeType: raw, Length: pointer(5), Collation: "utf8mb4_unicode_ci"}); ok {
			t.Errorf("accepted %q", raw)
		}
	}
	for _, raw := range []string{"CURRENT_TIMESTAMP(0)", "now()::date", "localtimestamp", "CURRENT_TIMESTAMP AT TIME ZONE 'UTC'"} {
		if _, ok := typedDefault("postgres", typedShape{kind: OffsetTimestamp, timeScale: 6}, raw); ok {
			t.Errorf("accepted offset clock %q", raw)
		}
	}
	c := expandedLedger("mysql")
	for _, id := range []IdentityFact{{Mode: "by_default", Seed: "2", Increment: "1"}, {Mode: "by_default", Seed: "1", Increment: "2"}, {Mode: "by_default", Increment: "1"}} {
		c.Tables[0].ColumnFacts[0].Identity = &id
		if _, err := hybridAdmission(c); err == nil {
			t.Errorf("assumed default counter for %+v", id)
		}
	}
}

func TestExpandedColumnReadback(t *testing.T) {
	for _, tc := range []struct {
		engine, name string
		change       func(*ColumnFact)
	}{
		{"mssql", "modified", func(c *ColumnFact) { c.Default = "(sysutcdatetime())" }},
		{"mssql", "created", func(c *ColumnFact) { c.TimeScale = pointer(6) }},
		{"mysql", "created", func(c *ColumnFact) { c.OnUpdateClock = false }},
		{"mysql", "groupset", func(c *ColumnFact) { c.NativeType = "set('admin','staff')" }},
		{"mysql", "full_label", func(c *ColumnFact) { c.Computed = "concat(family,' ',given)" }},
		{"postgres", "id", func(c *ColumnFact) { c.Identity.Cache = "1" }},
		{"postgres", "id", func(c *ColumnFact) { c.Identity.Mode = "by_default" }},
		{"postgres", "total", func(c *ColumnFact) { c.Computed = "qty * amount" }},
	} {
		c := expandedLedger(tc.engine)
		altered := cloneCatalog(c)
		for i, col := range altered.Tables[0].ColumnFacts {
			if col.Name == tc.name {
				tc.change(&altered.Tables[0].ColumnFacts[i])
			}
		}
		names, err := FreezeNames(c, c.Profile, nil)
		if err != nil {
			t.Fatal(err)
		}
		changed, err := compareScratchCatalog(c, altered, names, false, nil)
		if err != nil || changed.Fidelity != FidelityDifference {
			t.Errorf("wrong read-back result for %s %s: %v %v", tc.engine, tc.name, changed, err)
		}
	}
}

// Every renderer must consume the same checked expression. The receiving
// engine still has to pass structural and behavioural checks at run time.
func TestGeneratedArithmeticDirections(t *testing.T) {
	for _, source := range programEngines {
		c := commerceCatalog(source, "lab")
		integer := func(name string, i int) ColumnFact {
			typ := "int"
			if source == "postgres" {
				typ = "integer"
			}
			return ColumnFact{Name: name, Ordinal: i, NativeType: typ, Precision: pointer(10), Scale: pointer(0)}
		}
		total := integer("total", 3)
		total.Nullable, total.StoredComputed, total.Computed = true, true, "units * (price + 1)"
		c.Tables = []Table{normalizeTable(Table{Name: "bill", ColumnFacts: []ColumnFact{integer("units", 1), integer("price", 2), total}})}
		c.Description = describeCatalog(c)
		for _, target := range programEngines {
			t.Run(source+"_to_"+target, func(t *testing.T) {
				profile := EngineProfile{Engine: target, Version: fixtureVersion(target)}
				program, err := renderHybridProgram(c, profile, map[string]string{})
				if err != nil {
					t.Fatal(err)
				}
				quote := dialectFor(target).QuoteIdentifier
				if len(program.gaps) != 0 || !strings.Contains(program.script(), quote("units")+" * ("+quote("price")+" + 1)") {
					t.Fatal(program.script())
				}
				// This catalog qualifies for strict hybrid generation. An
				// integer-only division still needs a cross-engine refusal.
				div := cloneCatalog(c)
				div.Tables[0].ColumnFacts[2].Computed = "units / 2"
				div.Description = describeCatalog(div)
				_, err = renderHybridProgram(div, profile, map[string]string{})
				if (err == nil) != (source == target) {
					t.Fatalf("strict integer division %s to %s: %v", source, target, err)
				}
			})
		}
	}
}
