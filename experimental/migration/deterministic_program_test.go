package migration

// Tests for the in-package deterministic program renderer. They pin the
// rendered shape for every engine pair, the refusal of anything outside the
// closed scope, and the post-render lexical check that keeps hostile catalog
// text from becoming a second statement.

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

var programEngines = []string{"mssql", "mysql", "postgres"}

// renderCommerce renders the synthetic commerce catalog for one pair.
func renderCommerce(t *testing.T, source, target string, edit func(*Catalog)) (deterministicProgram, error) {
	t.Helper()
	c := commerceCatalog(source, "lab")
	if edit != nil {
		edit(&c)
	}
	return renderDeterministicProgram(c, EngineProfile{Engine: target, Namespace: "lab"})
}

// tableIndex finds a table in the catalog by name; the fixture is fixed.
func tableIndex(c *Catalog, name string) int {
	return slices.IndexFunc(c.Tables, func(t Table) bool { return t.Name == name })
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
					if err := checkProgramStatement(target, s.kind, s.table, s.object, s.sql); err != nil {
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
// must refuse it in every direction before rendering.
func TestDeterministicProgramRefusesHostileCheck(t *testing.T) {
	hostile := []string{
		"quantity > 0); DROP TABLE victim; --",
		"quantity > 0) ; DROP TABLE victim",
		"quantity > 0 /* hidden */",
		"dbo.evil(quantity) > 0",
		"quantity > (SELECT 1)",
	}
	for _, source := range programEngines {
		for _, target := range programEngines {
			for _, definition := range hostile {
				_, err := renderCommerce(t, source, target, func(c *Catalog) {
					items := &c.Tables[tableIndex(c, "order_items")]
					for i := range items.Objects {
						if items.Objects[i].Kind == CheckObject {
							items.Objects[i].Definition = definition
						}
					}
				})
				if err == nil {
					t.Errorf("%s to %s: hostile check %q rendered", source, target, definition)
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
			p, err := renderCommerce(t, source, target, func(c *Catalog) {
				items := &c.Tables[tableIndex(c, "order_items")]
				for i := range items.Objects {
					if items.Objects[i].Kind == CheckObject {
						items.Objects[i].Definition = "description <> 'x''; DROP TABLE victim; --'"
					}
				}
			})
			if err != nil {
				// Refusal is also safe; the property is that nothing splits.
				continue
			}
			if len(p.statements) != 9 {
				t.Errorf("%s to %s: literal split the program into %d statements", source, target, len(p.statements))
			}
		}
	}
}

// Identifiers are quoted with escaping. A hostile name either renders as one
// quoted identifier or is refused by the naming rules; it never adds a
// statement.
func TestDeterministicProgramQuotesHostileNames(t *testing.T) {
	names := []string{`x]; DROP TABLE victim; --`, "x`; DROP TABLE victim; --", `x"; DROP TABLE victim; --`}
	for _, source := range programEngines {
		for _, target := range programEngines {
			for _, name := range names {
				p, err := renderCommerce(t, source, target, func(c *Catalog) {
					i := tableIndex(c, "payments")
					c.Tables[i].Name = name
				})
				if err != nil {
					continue
				}
				if len(p.statements) != 9 {
					t.Errorf("%s to %s: name %q produced %d statements", source, target, name, len(p.statements))
				}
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
			c.Tables[0] = normalizeTable(c.Tables[0])
		},
		"name over the limit": func(c *Catalog) {
			c.Tables[0].Name = strings.Repeat("n", 130)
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

// MySQL's identity projection matches only lowercase table names of up to
// 48 characters, so a MySQL target refuses any other table name up front.
func TestDeterministicProgramRefusesMySQLIdentityNames(t *testing.T) {
	for _, name := range []string{"Customers", strings.Repeat("c", 49)} {
		_, err := renderCommerce(t, "mssql", "mysql", func(c *Catalog) { c.Tables[0].Name = name })
		if err == nil {
			t.Errorf("MySQL target accepted table name %q", name)
		}
	}
}

func TestCheckProgramStatement(t *testing.T) {
	cases := []struct {
		engine, sql string
		kind        programKind
		ok          bool
	}{
		{"postgres", `CREATE TABLE "t" ("a" bigint NOT NULL)`, programTable, true},
		{"postgres", `CREATE TABLE "lab"."t" ("a" bigint)`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" bigint); DROP TABLE "v"`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" text DEFAULT 'x;y')`, programTable, true},
		{"postgres", `CREATE TABLE "t" ("a;b" text)`, programTable, true},
		{"postgres", `CREATE TABLE "t" ("a" text DEFAULT 'x\';')`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" text DEFAULT 'open)`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" bigint) -- note`, programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" bigint) /* note */`, programTable, false},
		{"mysql", "CREATE TABLE `t` (`a` bigint) # note", programTable, false},
		{"postgres", `CREATE TABLE "t" ("a" bigint) # note`, programTable, true},
		{"mssql", "CREATE TABLE [t] ([a]]b] BIGINT)", programTable, true},
		{"mssql", "CREATE TABLE [t] ([a];DROP] BIGINT)", programTable, false},
		{"mysql", "CREATE TABLE `t` (`a``;` BIGINT)", programTable, true},
		{"postgres", `CREATE UNIQUE INDEX "o" ON "t" ("a")`, programIndex, true},
		{"postgres", `CREATE INDEX "o" ON "lab"."t" ("a")`, programIndex, false},
		{"postgres", `ALTER TABLE "t" ADD CONSTRAINT "o" FOREIGN KEY ("a") REFERENCES "p" ("a")`, programForeign, true},
		{"postgres", `ALTER TABLE "t" ADD CONSTRAINT "o" CHECK ("a" > 0)`, programForeign, false},
		{"postgres", `ALTER TABLE "t" ADD CONSTRAINT "o" CHECK ("a" > 0)`, programCheck, true},
		{"postgres", `ALTER TABLE "t" DROP CONSTRAINT "o"`, programCheck, false},
		{"postgres", `CREATE TABLE "t" ("a" bigint)`, programKind("view"), false},
	}
	for _, tc := range cases {
		err := checkProgramStatement(tc.engine, tc.kind, "t", "o", tc.sql)
		if (err == nil) != tc.ok {
			t.Errorf("%s %s %q: err = %v, want ok = %v", tc.engine, tc.kind, tc.sql, err, tc.ok)
		}
		if err != nil && !errors.Is(err, errProgramLexical) {
			t.Errorf("%q: error %v does not wrap errProgramLexical", tc.sql, err)
		}
	}
}

// FuzzDeterministicProgram renders the commerce catalog with fuzzed check
// text, default text and names. The property: rendering either refuses or
// yields exactly the fixture's nine statements, each passing the lexical
// check. Hostile text must never add, remove or split a statement.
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
		c := commerceCatalog(source, "lab")
		items := &c.Tables[tableIndex(&c, "order_items")]
		for i := range items.Objects {
			if items.Objects[i].Kind == CheckObject {
				items.Objects[i].Definition = check
			}
		}
		items.ColumnFacts[4].Default = defaultText
		payments := tableIndex(&c, "payments")
		c.Tables[payments].Name = name
		p, err := renderDeterministicProgram(c, EngineProfile{Engine: target, Namespace: "lab"})
		if err != nil {
			return
		}
		if len(p.statements) != 9 {
			t.Fatalf("%s to %s: %d statements from check %q, default %q, name %q",
				source, target, len(p.statements), check, defaultText, name)
		}
		for _, s := range p.statements {
			if err := checkProgramStatement(target, s.kind, s.table, s.object, s.sql); err != nil {
				t.Fatalf("accepted statement fails the lexical check: %q: %v", s.sql, err)
			}
		}
	})
}
