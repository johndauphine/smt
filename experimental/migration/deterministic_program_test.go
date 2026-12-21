package migration

// Tests for the in-package deterministic program renderer. They pin the
// rendered shape for every engine pair, the refusal of anything outside the
// closed scope (including expressions the renderer could only pass through
// its legacy string rewrites), the names the renderer emits, and the
// post-render check that keeps hostile catalog text from becoming a second
// statement or changing a statement's shape.

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/expr"
)

var programEngines = []string{"mssql", "mysql", "postgres"}

// renderCommerce renders the synthetic commerce catalog for one pair after
// an optional edit. The edited catalog is normalized and its description
// recomputed, so it reaches the program rules rather than failing the shape
// check.
func renderCommerce(t *testing.T, source, target string, edit func(*Catalog)) (deterministicProgram, error) {
	t.Helper()
	c := commerceCatalog(source, "lab")
	if edit != nil {
		edit(&c)
	}
	for i := range c.Tables {
		c.Tables[i] = normalizeTable(c.Tables[i])
	}
	c.Description = describeCatalog(c)
	return renderDeterministicProgram(c, EngineProfile{Engine: target, Namespace: "lab"})
}

// tableIndex finds a table in the catalog by name; the fixture is fixed.
func tableIndex(c *Catalog, name string) int {
	return slices.IndexFunc(c.Tables, func(t Table) bool { return t.Name == name })
}

// setCheck replaces the order_items check definition.
func setCheck(definition string) func(*Catalog) {
	return func(c *Catalog) {
		items := &c.Tables[tableIndex(c, "order_items")]
		for i := range items.Objects {
			if items.Objects[i].Kind == CheckObject {
				items.Objects[i].Definition = definition
			}
		}
	}
}

// renamePayments renames the payments table, which nothing references.
func renamePayments(name string) func(*Catalog) {
	return func(c *Catalog) { c.Tables[tableIndex(c, "payments")].Name = name }
}

func TestDeterministicProgramRendersEveryPair(t *testing.T) {
	wantKinds := []programKind{programTable, programTable, programTable, programTable,
		programIndex, programForeign, programForeign, programForeign, programCheck}
	for _, source := range programEngines {
		for _, target := range programEngines {
			t.Run(source+"_to_"+target, func(t *testing.T) {
				p, err := renderCommerce(t, source, target, nil)
				if err != nil {
					t.Fatalf("render: %v", err)
				}
				var kinds []programKind
				for _, s := range p.statements {
					kinds = append(kinds, s.kind)
					if err := checkProgramStatement(target, s); err != nil {
						t.Errorf("statement %q fails the lexical check: %v", s.sql, err)
					}
				}
				if !slices.Equal(kinds, wantKinds) {
					t.Errorf("statement kinds = %v, want %v", kinds, wantKinds)
				}
				script := p.script()
				if strings.Contains(script, "lab") {
					t.Errorf("script embeds the namespace:\n%s", script)
				}
				if strings.Count(script, ";\n") != len(p.statements) || !strings.HasSuffix(script, ";\n") {
					t.Errorf("script does not separate %d statements:\n%s", len(p.statements), script)
				}
				if want := []string{"customers", "orders", "order_items", "payments"}; !slices.Equal(p.order, want) {
					t.Errorf("order = %v, want %v", p.order, want)
				}
				primary := "pk_customers"
				if target == "mysql" {
					primary = "PRIMARY"
				}
				if !slices.Contains(p.names, NameBinding{"constraint", "customers", commerceCatalog(source, "lab").Tables[0].Constraints[0], primary}) {
					t.Errorf("primary key binding %q missing from %v", primary, p.names)
				}
				if p.source != source || p.target != target {
					t.Errorf("program engines = %s to %s", p.source, p.target)
				}
			})
		}
	}
}

func TestDeterministicProgramIsStable(t *testing.T) {
	for _, source := range programEngines {
		for _, target := range programEngines {
			a, errA := renderCommerce(t, source, target, nil)
			b, errB := renderCommerce(t, source, target, nil)
			if errA != nil || errB != nil || a.script() != b.script() {
				t.Fatalf("%s to %s: renders differ or fail: %v, %v", source, target, errA, errB)
			}
		}
	}
}

// The second design review's finding: a check predicate that closes the
// parenthesis and starts a new statement passes assessFacts. Program mode
// must refuse it in every direction before rendering. The independent
// review of the renderer found closed trees that the IR still cannot render
// for some targets; those reached the legacy fallback until strict mode.
func TestDeterministicProgramRefusesHostileOrUnrenderableChecks(t *testing.T) {
	everywhere := []string{
		"quantity > 0); DROP TABLE victim; --",
		"quantity > 0) ; DROP TABLE victim",
		"quantity > 0 /* hidden */",
		"dbo.evil(quantity) > 0",
		"evil(quantity) > 0",
		"quantity > (SELECT 1)",
		"description LIKE current_user",
		`description LIKE "a' OR 1=1 OR 'b"`,
		"quantity LIKE description",
		`(quantity LIKE "(") OR (description LIKE ")")`,
	}
	for _, source := range programEngines {
		for _, target := range programEngines {
			for _, definition := range everywhere {
				if _, err := renderCommerce(t, source, target, setCheck(definition)); err == nil {
					t.Errorf("%s to %s: check %q rendered", source, target, definition)
				}
			}
			// These render through the IR on PostgreSQL only.
			if target != "postgres" {
				for _, definition := range []string{"description AT TIME ZONE 'UTC' = 'x'", "CONCAT(description) = 'x'"} {
					if _, err := renderCommerce(t, source, target, setCheck(definition)); err == nil {
						t.Errorf("%s to %s: check %q rendered through the legacy pipeline", source, target, definition)
					}
				}
			}
		}
	}
}

// A literal that holds a quote, a separator and a comment marker stays one
// literal: the renderer escapes it and the lexical check skips it.
func TestDeterministicProgramKeepsHostileLiteralInsideOneStatement(t *testing.T) {
	for _, source := range programEngines {
		for _, target := range programEngines {
			p, err := renderCommerce(t, source, target, setCheck("description <> 'x''; DROP TABLE victim; --'"))
			if err != nil {
				t.Fatalf("%s to %s: escaped literal refused: %v", source, target, err)
			}
			if len(p.statements) != 9 {
				t.Errorf("%s to %s: literal split the program into %d statements", source, target, len(p.statements))
			}
		}
	}
}

// Identifiers are quoted with escaping. A hostile name renders as one quoted
// identifier (SQL Server), is slugged by SMT's own normalization
// (PostgreSQL), or is refused by the MySQL identity name rule; it never adds
// a statement.
func TestDeterministicProgramQuotesHostileNames(t *testing.T) {
	names := []string{`x]; DROP TABLE victim; --`, "x`; DROP TABLE victim; --", `x"; DROP TABLE victim; --`}
	for _, source := range programEngines {
		for _, target := range programEngines {
			for _, name := range names {
				p, err := renderCommerce(t, source, target, renamePayments(name))
				if target == "mysql" {
					if err == nil {
						t.Errorf("%s to mysql: name %q accepted", source, name)
					}
					continue
				}
				if err != nil {
					t.Fatalf("%s to %s: name %q refused: %v", source, target, name, err)
				}
				if len(p.statements) != 9 {
					t.Errorf("%s to %s: name %q produced %d statements", source, target, name, len(p.statements))
				}
			}
		}
	}
}

// The bound PostgreSQL primary key name is the renderer's own, including for
// names SMT normalizes (a leading digit) or hash-truncates (over 63 bytes).
func TestDeterministicProgramBindsEmittedPrimaryKeyNames(t *testing.T) {
	for _, name := range []string{"1payments", strings.Repeat("p", 70)} {
		for _, source := range programEngines {
			p, err := renderCommerce(t, source, "postgres", renamePayments(name))
			if err != nil {
				t.Fatalf("%s: %q refused: %v", source, name, err)
			}
			var bound string
			for _, b := range p.names {
				if b.Kind == "constraint" && b.Table == name && strings.HasPrefix(b.Physical, "pk_") {
					bound = b.Physical
				}
			}
			table := p.statements[3]
			if bound == "" || len(bound) > 63 || !strings.Contains(table.sql, `CONSTRAINT "`+bound+`" PRIMARY KEY (`) {
				t.Errorf("%s: %q bound primary key %q not emitted in:\n%s", source, name, bound, table.sql)
			}
		}
	}
}

func TestDeterministicProgramRefusesOutOfScopeCatalogs(t *testing.T) {
	cases := map[string]func(*Catalog){
		"catalog gap": func(c *Catalog) { c.Gaps = []CatalogGap{{Reason: "unknown"}} },
		"no tables":   func(c *Catalog) { c.Tables = nil },
		"computed column": func(c *Catalog) {
			c.Tables[0].ColumnFacts[0].Computed = "customer_id + 1"
		},
		"non-numeric default": func(c *Catalog) {
			c.Tables[0].ColumnFacts[3].Default = "0); DROP TABLE victim; --"
		},
		"open native type": func(c *Catalog) {
			c.Tables[0].ColumnFacts[0].NativeType = "bigint zerofill"
		},
		"unsigned on a signed type": func(c *Catalog) {
			c.Tables[0].ColumnFacts[0].Unsigned = true
		},
		"decimal facts disagree": func(c *Catalog) {
			c.Tables[0].ColumnFacts[3].NativeType = "decimal(12,2)"
		},
		"foreign key cycle": func(c *Catalog) {
			c.Tables[0].Objects = append(c.Tables[0].Objects, CatalogObject{
				Kind: ForeignObject, Name: "fk_customer_order", Columns: []string{"customer_id", "account_no"},
				RefColumns: []string{"customer_id", "order_id"}, RefSchema: "lab", RefTable: "orders",
				OnUpdate: "NO ACTION", OnDelete: "NO ACTION", Enabled: true, Trusted: true,
			})
		},
	}
	for name, edit := range cases {
		for _, source := range programEngines {
			for _, target := range programEngines {
				if _, err := renderCommerce(t, source, target, edit); err == nil {
					t.Errorf("%s: %s to %s rendered", name, source, target)
				}
			}
		}
	}
	if _, err := renderCommerce(t, "postgres", "sqlite", nil); err == nil {
		t.Error("an unsupported target engine rendered")
	}
}

// The program trusts only catalogs whose name lists equal what their facts
// imply, and only current fact catalogs.
func TestDeterministicProgramRefusesInvalidCatalogShape(t *testing.T) {
	cases := map[string]func(*Catalog){
		"legacy catalog":      func(c *Catalog) { c.Version = 0 },
		"stale description":   func(c *Catalog) { c.Description += " " },
		"unbound column list": func(c *Catalog) { c.Tables[0].Columns = c.Tables[0].Columns[:1] },
		"no namespace":        func(c *Catalog) { c.Profile.Namespace = "" },
	}
	for name, edit := range cases {
		c := commerceCatalog("mssql", "lab")
		edit(&c)
		if _, err := renderDeterministicProgram(c, EngineProfile{Engine: "postgres"}); err == nil {
			t.Errorf("%s: rendered", name)
		}
	}
}

// Identifier limits: a name over the server's limit is refused on SQL
// Server and MySQL. On PostgreSQL SMT's own normalization hash-truncates it,
// as `smt create` does, so it renders within 63 bytes.
func TestDeterministicProgramNameLimits(t *testing.T) {
	long := strings.Repeat("n", 130)
	for _, source := range programEngines {
		for _, target := range []string{"mssql", "mysql"} {
			if _, err := renderCommerce(t, source, target, renamePayments(long)); err == nil {
				t.Errorf("%s to %s: a 130-character table name rendered", source, target)
			}
		}
		p, err := renderCommerce(t, source, "postgres", renamePayments(long))
		if err != nil || len(p.statements[3].table) > 63 {
			t.Errorf("%s to postgres: long name not normalized: %v", source, err)
		}
	}
	// MySQL's identity projection matches only lowercase table names of up
	// to 48 characters, so a MySQL target refuses any other table name.
	for _, name := range []string{"Payments", strings.Repeat("p", 49)} {
		if _, err := renderCommerce(t, "mssql", "mysql", renamePayments(name)); err == nil {
			t.Errorf("MySQL target accepted table name %q", name)
		}
	}
	if _, err := renderCommerce(t, "mssql", "mysql", renamePayments(strings.Repeat("p", 48))); err != nil {
		t.Errorf("MySQL target refused a 48-character table name: %v", err)
	}
}

// Unique constraints render as unique indexes, so they share the index
// namespace; PostgreSQL keeps tables and indexes in one relation namespace;
// SQL Server tables and constraints share sys.objects; MySQL reserves the
// index name PRIMARY and keeps foreign key and check names schema-wide.
func TestDeterministicProgramNamespaces(t *testing.T) {
	addIndex := func(table, name string) func(*Catalog) {
		return func(c *Catalog) {
			i := tableIndex(c, table)
			c.Tables[i].Objects = append(c.Tables[i].Objects, CatalogObject{Kind: IndexObject, Name: name,
				Columns: []string{"customer_id"}, Enabled: true, Trusted: true})
		}
	}
	renameCheck := func(name string) func(*Catalog) {
		return func(c *Catalog) {
			items := &c.Tables[tableIndex(c, "order_items")]
			for i := range items.Objects {
				if items.Objects[i].Kind == CheckObject {
					items.Objects[i].Name = name
				}
			}
		}
	}
	refused := map[string]struct {
		edit    func(*Catalog)
		targets []string
	}{
		"unique and index differing in case": {addIndex("customers", "UQ_CUSTOMER_ACCOUNT"), programEngines},
		"same index name on two tables":      {addIndex("orders", "uq_customer_account"), []string{"postgres"}},
		"index named like a table":           {addIndex("orders", "payments"), []string{"postgres"}},
		"index named like a primary key":     {addIndex("orders", "pk_payments"), []string{"postgres"}},
		"index named PRIMARY":                {addIndex("customers", "primary"), []string{"mysql"}},
		"table named like a primary key":     {renamePayments("pk_orders"), []string{"mssql", "postgres"}},
		"check named like a foreign key":     {renameCheck("fk_payment_order"), []string{"mssql", "mysql"}},
		"check named like a table":           {renameCheck("orders"), []string{"mssql"}},
		"index named like its primary key":   {addIndex("customers", "pk_customers"), []string{"mssql", "postgres"}},
		"index named like its foreign key":   {addIndex("orders", "fk_order_customer"), []string{"mysql"}},
		"table with the catalog prefix":      {renamePayments("pg_type"), []string{"postgres"}},
		"table with the catalog prefix case": {renamePayments("PG_Proc"), []string{"mysql", "postgres"}}, // uppercase is outside the MySQL identity pattern
	}
	for name, c := range refused {
		for _, target := range programEngines {
			_, err := renderCommerce(t, "postgres", target, c.edit)
			if want := slices.Contains(c.targets, target); want != (err != nil) {
				t.Errorf("%s on %s: err = %v, want refusal = %v", name, target, err, want)
			}
		}
	}
}

func TestCheckProgramStatement(t *testing.T) {
	type tc struct {
		engine, sql string
		kind        programKind
		ok          bool
	}
	cases := []tc{
		{"postgres", `CREATE TABLE "t" ("a" bigint NOT NULL)`, programTable, true},
		{"postgres", `CREATE TABLE "lab"."t" ("a" bigint)`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" bigint); DROP TABLE "v"`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" text DEFAULT 'x;y')`, programTable, true},
		{"postgres", `CREATE TABLE "t" ("a;b" text)`, programTable, true},
		{"postgres", `CREATE TABLE "t" ("a" text DEFAULT 'x\';')`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" text DEFAULT 'open)`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" bigint) -- note`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" bigint) /* note */`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" bigint) WITH (fillfactor=10)`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" text DEFAULT $a$x$a$)`, programTable, false},
		{"mysql", "CREATE TABLE `t` (`a` bigint) # note", programTable, false},
		{"mysql", "CREATE TABLE `t` (`a` bigint)" + mysqlTableOptions, programTable, true},
		{"mysql", "CREATE TABLE `t` (`a` bigint) ENGINE=MyISAM", programTable, false},
		{"mssql", "CREATE TABLE [t] ([a]]b] BIGINT)", programTable, true},
		{"mssql", "CREATE TABLE [t] ([a];DROP] BIGINT)", programTable, false},
		{"mysql", "CREATE TABLE `t` (`a``;` BIGINT)", programTable, true},
		{"postgres", `CREATE UNIQUE INDEX "o" ON "t" ("a")`, programIndex, true},
		{"postgres", `CREATE INDEX "o" ON "lab"."t" ("a")`, programIndex, false},
		{"postgres", `CREATE INDEX "o" ON "t" ("a") WHERE "a" > 0`, programIndex, false},
		{"postgres", `ALTER TABLE "t" ADD CONSTRAINT "o" FOREIGN KEY ("a") REFERENCES "p" ("a")`, programForeign, true},
		{"postgres", `ALTER TABLE "t" ADD CONSTRAINT "o" FOREIGN KEY ("a") REFERENCES "p" ("a") ON DELETE CASCADE ON UPDATE NO ACTION`, programForeign, true},
		{"postgres", `ALTER TABLE "t" ADD CONSTRAINT "o" FOREIGN KEY ("a") REFERENCES "q" ("a")`, programForeign, false},
		{"postgres", `ALTER TABLE "t" ADD CONSTRAINT "o" FOREIGN KEY ("a") REFERENCES "p" ("a") NOT VALID`, programForeign, false},
		{"postgres", `ALTER TABLE "t" ADD CONSTRAINT "o" CHECK ("a" > 0)`, programForeign, false},
		{"postgres", `ALTER TABLE "t" ADD CONSTRAINT "o" CHECK ("a" > 0)`, programCheck, true},
		{"postgres", `ALTER TABLE "t" ADD CONSTRAINT "o" CHECK ("a" LIKE "(") OR ("b" LIKE ")")`, programCheck, false},
		{"postgres", `ALTER TABLE "t" DROP CONSTRAINT "o"`, programCheck, false},
		{"postgres", `CREATE TABLE "t" ("a" bigint)`, programKind("view"), false},
	}
	for _, c := range cases {
		s := programStatement{sql: c.sql, kind: c.kind, table: "t", object: "o", ref: "p"}
		err := checkProgramStatement(c.engine, s)
		if (err == nil) != c.ok {
			t.Errorf("%s %s %q: err = %v, want ok = %v", c.engine, c.kind, c.sql, err, c.ok)
		}
		if err != nil && !errors.Is(err, errProgramLexical) {
			t.Errorf("%q: error %v does not wrap errProgramLexical", c.sql, err)
		}
	}
	// A table with a primary key must carry the bound name.
	table := programStatement{sql: `CREATE TABLE "t" ("a" bigint, CONSTRAINT "pk_t" PRIMARY KEY ("a"))`, kind: programTable, table: "t", object: "t"}
	for primary, ok := range map[string]bool{"pk_t": true, "pk_other": false} {
		table.primary = primary
		if err := checkProgramStatement("postgres", table); (err == nil) != ok {
			t.Errorf("primary %q: err = %v, want ok = %v", primary, err, ok)
		}
	}
}

// independentCheckRender renders a commerce order_items check straight
// through the expression IR, without the DDL renderer: the source text is
// parsed in the source dialect and rendered for the target, with the
// fixture's column classes. A program check must carry exactly this
// predicate, so no text from any other path (the legacy rewrites, an
// override, the raw catalog) can be mistaken for IR output.
func independentCheckRender(check, source, target string) (string, error) {
	columns := map[string]expr.ColInfo{"description": {Textual: true}}
	for _, name := range []string{"customer_id", "order_id", "line_no", "product_id", "quantity", "unit_price"} {
		columns[name] = expr.ColInfo{}
	}
	return expr.Render(expr.ParseCheck(check, source), expr.Opts{
		Target: target, Source: source, Kind: "check", Columns: columns,
		QuoteIdent: func(name string) string { return programQuote(target, driver.NormalizeIdentifier(target, name)) },
	})
}

// FuzzDeterministicProgram renders the commerce catalog with fuzzed check
// text, default text and names. Properties, the last independent of the
// program's own lexical check:
//   - rendering either refuses or yields exactly the fixture's nine
//     statements, each passing checkProgramStatement;
//   - every accepted check predicate equals the predicate the expression
//     IR renders on its own (independentCheckRender), so no text reached
//     the statement through any other path.
func FuzzDeterministicProgram(f *testing.F) {
	seeds := []string{
		"quantity > 0",
		"quantity > 0); DROP TABLE victim; --",
		"description <> 'x''; DROP TABLE victim; --'",
		"quantity IN (1, 2, 3)",
		`"quantity" > 0`,
		"[quantity] > 0",
		"`quantity` > 0",
		"quantity > 0 -- tail",
		"quantity > 0 /* tail */",
		"description LIKE 'a\\_%'",
		"description LIKE current_user",
		`(quantity LIKE "(") OR (description LIKE ")")`,
		"$a$x$a$ = description",
		"x]; DROP TABLE victim; --",
		"0",
		"(1)",
		"NULL",
	}
	for i, s := range seeds {
		f.Add(s, s, seeds[(i+1)%len(seeds)], uint8(i))
	}
	f.Fuzz(func(t *testing.T, check, defaultText, name string, pair uint8) {
		source := programEngines[int(pair)%3]
		target := programEngines[int(pair/3)%3]
		p, err := renderCommerce(t, source, target, func(c *Catalog) {
			setCheck(check)(c)
			c.Tables[tableIndex(c, "order_items")].ColumnFacts[4].Default = defaultText
			renamePayments(name)(c)
		})
		if err != nil {
			return
		}
		if len(p.statements) != 9 {
			t.Fatalf("%s to %s: %d statements from check %q, default %q, name %q",
				source, target, len(p.statements), check, defaultText, name)
		}
		for _, s := range p.statements {
			if err := checkProgramStatement(target, s); err != nil {
				t.Fatalf("accepted statement fails the lexical check: %q: %v", s.sql, err)
			}
			if s.kind == programCheck {
				prefix := "ALTER TABLE " + programQuote(target, s.table) + " ADD CONSTRAINT " + programQuote(target, s.object) + " CHECK "
				predicate := strings.TrimPrefix(s.sql, prefix)
				want, err := independentCheckRender(check, source, target)
				if err != nil || (predicate != want && predicate != "("+want+")") {
					t.Fatalf("%s to %s: check %q rendered %q, not the IR's own %q (%v)", source, target, check, predicate, want, err)
				}
			}
		}
	})
}
