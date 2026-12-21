package migration

// Tests for hybrid programs (phase 3, milestone 2 of
// docs/hybrid-ai-migration-plan.md). They pin the skeleton's gaps and their
// target context, composition and provenance on every engine pair, the
// refusal of fills the fragment grammar refuses, the hybrid scope, and the
// native scratch paths: a hybrid program runs byte for byte only after the
// factory renders it again with its own fills, and the reference source
// copy places the source expressions verbatim.

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/ddl/fragment"
	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/expr"
)

// Expressions outside the expression IR that pass the fragment grammar in
// every dialect, so the renderer leaves a gap for each and the source copy
// can place them verbatim.
const (
	hybridCheck   = "abs(quantity) > 0"
	hybridDefault = "abs(-1)"
)

// hybridCommerce returns the commerce catalog with the order_items check and
// the quantity default moved outside the expression IR, normalized and
// described like renderCommerce's.
func hybridCommerce(source string, edit func(*Catalog)) Catalog {
	c := commerceCatalog(source, "lab")
	setCheck(hybridCheck)(&c)
	items := &c.Tables[tableIndex(&c, "order_items")]
	for i := range items.ColumnFacts {
		if items.ColumnFacts[i].Name == "quantity" {
			items.ColumnFacts[i].Default = hybridDefault
		}
	}
	if edit != nil {
		edit(&c)
	}
	for i := range c.Tables {
		c.Tables[i] = normalizeTable(c.Tables[i])
	}
	c.Description = describeCatalog(c)
	return c
}

// hybridFills fills every gap of a skeleton with the same expression the
// source holds, which the fragment grammar accepts on every target.
func hybridFills(skeleton deterministicProgram) map[string]string {
	fills := map[string]string{}
	for _, g := range skeleton.gaps {
		fills[g.ID] = hybridDefault
		if g.Kind == gaps.Check {
			fills[g.ID] = hybridCheck
		}
	}
	return fills
}

// The chosen expressions must stay outside the IR, or these tests would
// exercise the deterministic path instead.
func TestHybridFixtureIsOutsideTheIR(t *testing.T) {
	for _, d := range programEngines {
		source := driver.Canonicalize(d)
		if expr.Closed(expr.ParseCheck(hybridCheck, source)) || expr.Closed(expr.ParseDefault(hybridDefault, source)) {
			t.Fatalf("%s: a hybrid fixture expression is inside the expression IR", d)
		}
	}
}

func TestMySQLHybridUsesOnlyBuilderPrivileges(t *testing.T) {
	profile := EngineProfile{Engine: "mysql", Namespace: "lab"}
	for _, source := range programEngines {
		for _, withGaps := range []bool{false, true} {
			c := commerceCatalog(source, "lab")
			if withGaps {
				c = hybridCommerce(source, nil)
			}
			skeleton, err := renderHybridProgram(c, profile, nil)
			if err != nil {
				t.Fatal(err)
			}
			p, err := renderHybridProgram(c, profile, hybridFills(skeleton))
			if err != nil {
				t.Fatal(err)
			}
			sql := p.script()
			if strings.Contains(sql, "ALTER TABLE") || strings.Count(sql, " FOREIGN KEY (") != 3 ||
				strings.Count(sql, " CHECK (") != 1 || strings.Count(sql, " ON DELETE CASCADE ON UPDATE CASCADE") != 3 ||
				strings.Count(sql, "CREATE UNIQUE INDEX") != 1 || len(p.statements) != 5 {
				t.Fatalf("%s to mysql (gaps %t): lost constraints or requires ALTER:\n%s", source, withGaps, sql)
			}
			// The fixture lists order_items before orders. Parent tables and
			// their unique indexes must already exist when a child is built.
			var created []string
			for _, s := range p.statements {
				if s.kind == programTable {
					created = append(created, s.table)
				} else if s.kind != programIndex || len(created) == 0 || created[len(created)-1] != s.table {
					t.Fatalf("unexpected statement or index order: %+v", s)
				}
			}
			if !slices.Equal(created, p.order) || slices.Index(created, "orders") >= slices.Index(created, "order_items") {
				t.Fatalf("creation order %v, want %v", created, p.order)
			}
			if again, err := p.rerender(c, profile); err != nil || !sameProgram(again, p) {
				t.Fatalf("MySQL rerender changed: %v", err)
			}
		}
		ordinary, err := renderCommerce(t, source, "mysql", nil)
		if err != nil || strings.Count(ordinary.script(), "ALTER TABLE") != 4 {
			t.Fatalf("deterministic verification must retain ordinary renderer output: %v", err)
		}
	}
}

func TestMySQLHybridRefusesCyclesBeforeBuilding(t *testing.T) {
	c := hybridCommerce("mysql", func(c *Catalog) {
		customers := &c.Tables[tableIndex(c, "customers")]
		customers.Objects = append(customers.Objects, CatalogObject{
			Kind: ForeignObject, Name: "fk_customer_order", Columns: []string{"customer_id", "account_no"},
			RefColumns: []string{"customer_id", "order_id"}, RefSchema: "lab", RefTable: "orders",
			OnUpdate: "NO ACTION", OnDelete: "NO ACTION", Enabled: true, Trusted: true,
		})
	})
	if p, err := renderHybridProgram(c, EngineProfile{Engine: "mysql", Namespace: "lab"}, nil); err == nil || p.script() != "" {
		t.Fatal("a cycle must not produce a partial script or deferred ALTER")
	}
}

func TestHybridSkeletonHoldsTheGaps(t *testing.T) {
	for _, source := range programEngines {
		for _, target := range programEngines {
			t.Run(source+"_to_"+target, func(t *testing.T) {
				c := hybridCommerce(source, nil)
				profile := EngineProfile{Engine: target, Namespace: "lab"}
				p, err := renderHybridProgram(c, profile, nil)
				if err != nil {
					t.Fatalf("skeleton: %v", err)
				}
				if !p.hybrid || !p.skeleton || len(p.gaps) != 2 || p.fills != nil || p.provenance != nil {
					t.Fatalf("skeleton = hybrid %t, skeleton %t, %d gaps", p.hybrid, p.skeleton, len(p.gaps))
				}
				kinds := map[gaps.Kind]ProgramGap{}
				for _, g := range p.gaps {
					kinds[g.Kind] = g
					if g.Table != "order_items" || !strings.Contains(p.script(), "<<smt-gap:") {
						t.Errorf("gap %s on %q, or no placeholder in the skeleton", g.ID, g.Table)
					}
					want := len(c.Tables[tableIndex(&c, "order_items")].Columns)
					if g.Kind == gaps.Default {
						want = 0 // a default names no column
					}
					if len(g.TargetColumns) != want || (want > 0 && !slices.Contains(g.TargetColumns, "quantity")) {
						t.Errorf("gap %s target columns = %v", g.ID, g.TargetColumns)
					}
				}
				if kinds[gaps.Default].TargetSite != "quantity" || kinds[gaps.Default].SourceExpr != hybridDefault {
					t.Errorf("default gap = %+v", kinds[gaps.Default])
				}
				if kinds[gaps.Check].SourceExpr != hybridCheck || kinds[gaps.Check].TargetTable == "" || kinds[gaps.Check].TargetSite == "" {
					t.Errorf("check gap = %+v", kinds[gaps.Check])
				}
				if _, err := p.rerender(c, profile); err == nil {
					t.Error("a skeleton rendered for execution")
				}
				if _, err := renderDeterministicProgram(c, profile); err == nil {
					t.Error("the deterministic path accepted a hybrid catalog")
				}
			})
		}
	}
}

func TestHybridProgramComposesEveryPair(t *testing.T) {
	for _, source := range programEngines {
		for _, target := range programEngines {
			t.Run(source+"_to_"+target, func(t *testing.T) {
				c := hybridCommerce(source, nil)
				profile := EngineProfile{Engine: target, Namespace: "lab"}
				skeleton, err := renderHybridProgram(c, profile, nil)
				if err != nil {
					t.Fatalf("skeleton: %v", err)
				}
				fills := hybridFills(skeleton)
				p, err := renderHybridProgram(c, profile, fills)
				if err != nil {
					t.Fatalf("compose: %v", err)
				}
				if !p.hybrid || p.skeleton || !maps.Equal(p.fills, fills) || len(p.provenance) != len(fills) {
					t.Fatalf("program = hybrid %t, skeleton %t, %d provenance spans", p.hybrid, p.skeleton, len(p.provenance))
				}
				if strings.Contains(p.script(), "<<smt-gap:") || !slices.Equal(p.names, skeleton.names) {
					t.Fatal("placeholder left in the program, or names moved")
				}
				// Each span holds exactly its fill; putting the placeholders
				// back yields the skeleton, so every other byte is the
				// renderer's.
				restored := make([]string, len(p.statements))
				for i, s := range p.statements {
					restored[i] = s.sql
				}
				for i := len(p.provenance) - 1; i >= 0; i-- {
					span := p.provenance[i]
					sql := restored[span.Statement]
					if got := sql[span.Offset : span.Offset+span.Length]; got != fills[span.Gap] {
						t.Fatalf("span %d holds %q, want the fill for %s", i, got, span.Gap)
					}
					placeholder := skeletonPlaceholder(skeleton, span.Gap)
					restored[span.Statement] = sql[:span.Offset] + placeholder + sql[span.Offset+span.Length:]
				}
				for i, s := range skeleton.statements {
					if restored[i] != s.sql || p.statements[i].kind != s.kind {
						t.Errorf("statement %d differs from the skeleton outside its spans", i+1)
					}
				}
				again, err := p.rerender(c, profile)
				if err != nil || !sameProgram(again, p) {
					t.Fatalf("rerender is not stable: %v", err)
				}
			})
		}
	}
}

// skeletonPlaceholder finds the placeholder for gap id in a skeleton's text.
func skeletonPlaceholder(skeleton deterministicProgram, id string) string {
	script := skeleton.script()
	end := strings.Index(script, ":"+id+">>")
	start := strings.LastIndex(script[:end], "<<smt-gap:")
	return script[start : end+len(":"+id+">>")]
}

func TestHybridProgramRefusesBadFills(t *testing.T) {
	c := hybridCommerce("mssql", nil)
	profile := EngineProfile{Engine: "postgres", Namespace: "lab"}
	skeleton, err := renderHybridProgram(c, profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	var check, def string
	for _, g := range skeleton.gaps {
		if g.Kind == gaps.Check {
			check = g.ID
		} else {
			def = g.ID
		}
	}
	grammar := []struct {
		name, gap, fill string
		code            fragment.Code
	}{
		{"second statement", check, "quantity > 0; DROP TABLE x", fragment.CodeSeparator},
		{"comment", check, "quantity > 0 -- x", fragment.CodeComment},
		{"unknown column", check, "abs(qty) > 0", fragment.CodeColumn},
		{"value for a check", check, "abs(quantity)", fragment.CodeShape},
		{"unlisted function", def, "pg_sleep(1)", fragment.CodeFunction},
		{"column in a default", def, "abs(quantity)", fragment.CodeColumn},
		{"empty", def, "", fragment.CodeEmpty},
	}
	for _, tc := range grammar {
		fills := hybridFills(skeleton)
		fills[tc.gap] = tc.fill
		_, err := renderHybridProgram(c, profile, fills)
		var refused *FragmentError
		if !errors.As(err, &refused) || refused.Gap != tc.gap || refused.Code != tc.code {
			t.Errorf("%s: err = %v, want %s on %s", tc.name, err, tc.code, tc.gap)
		} else if strings.Contains(err.Error(), tc.fill) && tc.fill != "" {
			t.Errorf("%s: the error quotes the fill", tc.name)
		}
	}

	missing := hybridFills(skeleton)
	delete(missing, def)
	extra := hybridFills(skeleton)
	extra["default:other:col"] = "1"
	swapped := hybridFills(skeleton)
	delete(swapped, def)
	swapped["default:other:col"] = "1"
	for name, fills := range map[string]map[string]string{"missing": missing, "extra": extra, "unknown gap": swapped, "empty map": {}} {
		if _, err := renderHybridProgram(c, profile, fills); err == nil {
			t.Errorf("%s fills accepted", name)
		}
	}
}

func TestHybridAdmissionScope(t *testing.T) {
	items := func(c *Catalog) *Table { return &c.Tables[tableIndex(c, "order_items")] }
	column := func(c *Catalog, name string) *ColumnFact {
		t := items(c)
		return &t.ColumnFacts[slices.IndexFunc(t.ColumnFacts, func(f ColumnFact) bool { return f.Name == name })]
	}
	refused := []struct {
		name, reason string
		edit         func(*Catalog)
	}{
		{"check outside the grammar", string(fragment.CodeComment), setCheck("abs(quantity) > 0 -- note")},
		{"check on an unknown column", string(fragment.CodeColumn), setCheck("abs(qty) > 0")},
		{"default on a text column", "outside the hybrid scope", func(c *Catalog) {
			col := column(c, "description")
			col.HasDefault, col.Default = true, "upper('x')"
		}},
		{"default inside the IR", "inside the expression IR", func(c *Catalog) { column(c, "quantity").Default = "1 + 1" }},
		{"default naming a column", string(fragment.CodeColumn), func(c *Catalog) { column(c, "quantity").Default = "abs(line_no)" }},
		{"other catalog finding", "unsupported_object", func(c *Catalog) {
			c.Gaps = append(c.Gaps, CatalogGap{Reason: "unsupported_object", Table: "orders", Object: "trg"})
		}},
	}
	for _, tc := range refused {
		c := hybridCommerce("mysql", tc.edit)
		if _, err := hybridAdmission(c); err == nil || !strings.Contains(err.Error(), tc.reason) {
			t.Errorf("%s: err = %v, want %q", tc.name, err, tc.reason)
		}
		if _, err := renderHybridProgram(c, EngineProfile{Engine: "postgres", Namespace: "lab"}, nil); err == nil {
			t.Errorf("%s: skeleton rendered", tc.name)
		}
	}
	// A catalog inside the IR has no hybrid sites and a gapless program.
	c := commerceCatalog("mysql", "lab")
	if admitted, err := hybridAdmission(c); err != nil || len(admitted) != 0 {
		t.Fatalf("closed catalog: %v, %d sites", err, len(admitted))
	}
}

// hybridRoutes is the native fixture's routes catalog with a default and
// a check outside the expression IR, so the fake database, which knows
// only these tables, can run a hybrid program and read it back.
func hybridRoutes(engine, namespace string, identity bool) Catalog {
	c := syntheticRoutes(engine, namespace, identity)
	route, stop := &c.Tables[tableIndex(&c, "route")], &c.Tables[tableIndex(&c, "stop")]
	route.ColumnFacts[1].Default = routesDefault
	stop.Objects = append(stop.Objects, CatalogObject{Name: "ck_stop_no", Kind: CheckObject, Columns: []string{"stopno"},
		Definition: routesCheck, Enabled: true, Trusted: true})
	for i := range c.Tables {
		c.Tables[i] = normalizeTable(c.Tables[i])
	}
	c.Description = describeCatalog(c)
	return c
}

const (
	routesCheck   = "abs(stopno) > 0"
	routesDefault = "abs(1)"
)

// hybridScratch builds the native fixture with the hybrid routes catalog
// on both fake databases, and a target request for the rendered program.
// The fake database reports its own engine's identity facts, which differ
// from a cross-engine projection, so read-back can pass only without an
// identity column; a MySQL source copy needs none either, since the
// fixture's identity is outside MySQL's source reproduction subset.
func hybridScratch(t *testing.T, source, target string, identity bool) (*nativeScratch, *fakeScratchDB, *fakeScratchDB, ScratchRequest, deterministicProgram) {
	t.Helper()
	factory, sourceDB, targetDB, _ := scratchFixture(t, source, target, identity)
	sourceDB.catalog = hybridRoutes(source, sourceDB.trust.Namespace, identity)
	targetDB.catalog = hybridRoutes(target, targetDB.trust.Namespace, identity)
	c := hybridRoutes(source, "carrier", identity)
	profile := EngineProfile{Engine: target, Version: fixtureVersion(target)}
	skeleton, err := renderHybridProgram(c, profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	fills := map[string]string{}
	for _, g := range skeleton.gaps {
		fills[g.ID] = routesDefault
		if g.Kind == gaps.Check {
			fills[g.ID] = routesCheck
		}
	}
	program, err := renderHybridProgram(c, profile, fills)
	if err != nil {
		t.Fatal(err)
	}
	names, err := FreezeNames(c, profile, program.names)
	if err != nil {
		t.Fatal(err)
	}
	req := ScratchRequest{Side: TargetSide, Engine: target, SourceCatalog: c, Names: names,
		Script: program.script(), program: &program, hybrid: true}
	return factory, sourceDB, targetDB, req, program
}

func TestNativeScratchRunsHybridProgram(t *testing.T) {
	for _, pair := range [][2]string{{"mssql", "postgres"}, {"postgres", "mssql"}, {"postgres", "mysql"}} {
		t.Run(pair[0]+"_to_"+pair[1], func(t *testing.T) {
			factory, _, targetDB, req, program := hybridScratch(t, pair[0], pair[1], false)
			if len(program.gaps) != 2 {
				t.Fatalf("program has %d gaps", len(program.gaps))
			}
			session, build, err := factory.Open(t.Context(), req)
			if err != nil || session == nil || build.Fidelity != FidelityPass {
				t.Fatalf("open: %v, build %+v", err, build)
			}
			for _, statement := range program.statements {
				if !slices.Contains(targetDB.ddl, statement.sql) {
					t.Errorf("statement did not run byte for byte: %s", statement.sql)
				}
			}
			for _, fill := range []string{routesCheck, routesDefault} {
				if !slices.ContainsFunc(targetDB.ddl, func(sql string) bool { return strings.Contains(sql, fill) }) {
					t.Errorf("fill %q did not reach the database", fill)
				}
			}
			if err := session.Close(t.Context()); err != nil || len(targetDB.created) != 0 || targetDB.lock {
				t.Fatalf("close: %v, created %v", err, targetDB.created)
			}
		})
	}
}

func TestNativeScratchRefusesAlteredHybridProgram(t *testing.T) {
	factory, _, targetDB, req, program := hybridScratch(t, "mssql", "postgres", false)
	var check, def string
	for _, g := range program.gaps {
		if g.Kind == gaps.Check {
			check = g.ID
		} else {
			def = g.ID
		}
	}
	// Fills edited after rendering: the program's bytes no longer match
	// what the factory renders from its fills.
	edited := program
	edited.fills = map[string]string{check: "abs(stopno) > 1", def: "abs(2)"}
	// A fill the grammar refuses, carried by the program.
	hostile := program
	hostile.fills = map[string]string{check: "stopno > 0; DROP TABLE x", def: routesDefault}
	skeleton, err := renderHybridProgram(req.SourceCatalog, req.Names.Profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	deterministic := program
	deterministic.hybrid = false
	cases := map[string]func(*ScratchRequest){
		"edited fills":   func(r *ScratchRequest) { r.program = &edited },
		"refused fill":   func(r *ScratchRequest) { r.program = &hostile },
		"skeleton":       func(r *ScratchRequest) { r.program, r.Script = &skeleton, skeleton.script() },
		"mode mismatch":  func(r *ScratchRequest) { r.hybrid = false },
		"not hybrid":     func(r *ScratchRequest) { r.program, r.hybrid = &deterministic, false },
		"no program":     func(r *ScratchRequest) { r.program = nil },
		"edited script":  func(r *ScratchRequest) { r.Script += "\n" },
		"closed catalog": func(r *ScratchRequest) { r.SourceCatalog = syntheticRoutes("mssql", "carrier", false) },
		"source side":    func(r *ScratchRequest) { r.Side, r.Engine = SourceSide, "mssql" },
	}
	for name, edit := range cases {
		r := req
		edit(&r)
		if session, _, err := factory.Open(t.Context(), r); err == nil || session != nil {
			t.Errorf("%s: hybrid program accepted", name)
		}
	}
	if targetDB.lock || len(targetDB.ddl) != 0 {
		t.Fatalf("a refused program reached the database: %v", targetDB.ddl)
	}
}

func TestNativeScratchRunsHybridSourceCopy(t *testing.T) {
	for _, pair := range [][2]string{{"mssql", "postgres"}, {"postgres", "mssql"}, {"mysql", "postgres"}} {
		source := pair[0]
		t.Run(source, func(t *testing.T) {
			factory, sourceDB, _, req, _ := hybridScratch(t, source, pair[1], source != "mysql")
			names, err := FreezeNames(req.SourceCatalog, EngineProfile{Engine: source, Version: fixtureVersion(source)}, nil)
			if err != nil {
				t.Fatal(err)
			}
			req = ScratchRequest{Side: SourceSide, Engine: source, SourceCatalog: req.SourceCatalog, Names: names, hybrid: true}
			session, build, err := factory.Open(t.Context(), req)
			if err != nil || session == nil || build.Fidelity != FidelityPass {
				t.Fatalf("open: %v, build %+v", err, build)
			}
			for _, want := range []string{"CHECK (" + routesCheck + ")", "DEFAULT (" + routesDefault + ")"} {
				if !slices.ContainsFunc(sourceDB.ddl, func(sql string) bool { return strings.Contains(sql, want) }) {
					t.Errorf("source copy does not place %q verbatim", want)
				}
			}
			if err := session.Close(t.Context()); err != nil || len(sourceDB.created) != 0 {
				t.Fatalf("close: %v, created %v", err, sourceDB.created)
			}

			// The verbatim expressions use the catalog's own names, so any
			// other source binding is refused before the lease.
			renamed := req
			renamed.Names = cloneNames(names)
			renamed.Names.Names[len(renamed.Names.Names)-1].Physical = "elsewhere"
			if session, _, err := factory.Open(t.Context(), renamed); err == nil || session != nil {
				t.Error("hybrid source copy accepted renamed source bindings")
			}

			// Without hybrid mode the same catalog stays refused.
			req.hybrid = false
			if session, _, err := factory.Open(t.Context(), req); err == nil || session != nil {
				t.Error("non-hybrid source copy accepted a hybrid catalog")
			}
		})
	}
}

// ungrammaticalProgram composes a hybrid program the way hybridProgram
// does but skips the fragment grammar, so its bytes, gaps, fills and
// provenance agree with one another. Only the execution boundary's own
// grammar check can refuse it.
func ungrammaticalProgram(t *testing.T, c Catalog, profile EngineProfile, valid deterministicProgram, fills map[string]string) deterministicProgram {
	t.Helper()
	admitted, err := hybridAdmission(c)
	if err != nil {
		t.Fatal(err)
	}
	sites, err := gaps.NewSites(nil)
	if err != nil {
		t.Fatal(err)
	}
	skeleton, err := renderProgram(c, profile, programMode{admitted: admitted, sites: sites})
	if err != nil {
		t.Fatal(err)
	}
	filledSites, err := gaps.NewSites(fills)
	if err != nil {
		t.Fatal(err)
	}
	filled, err := renderProgram(c, profile, programMode{admitted: admitted, sites: filledSites})
	if err != nil {
		t.Fatalf("the ungrammatical fill fails the post-render check, so this test proves nothing: %v", err)
	}
	composed, provenance, err := composeProgram(skeleton.statements, sites, fills)
	if err != nil || len(composed) != len(filled.statements) {
		t.Fatalf("compose: %v", err)
	}
	for i := range composed {
		if composed[i] != filled.statements[i].sql {
			t.Fatalf("statement %d is not self-consistent", i+1)
		}
	}
	filled.hybrid, filled.gaps, filled.fills, filled.provenance = true, valid.gaps, fills, provenance
	return filled
}

// The central invariant of the milestone: a fill the grammar refuses never
// reaches the database, even inside a program whose every recorded part
// agrees. Without the re-check at the execution boundary this program
// would run.
func TestNativeScratchRechecksFillsAtTheBoundary(t *testing.T) {
	factory, _, targetDB, req, program := hybridScratch(t, "mssql", "postgres", false)
	const hostileFill = "stopno > 0 OR (SELECT count(*) FROM pg_class) > 0"
	fills := maps.Clone(program.fills)
	var check string
	for _, g := range program.gaps {
		if g.Kind == gaps.Check {
			check = g.ID
		}
	}
	fills[check] = hostileFill
	if err := fragment.Check(hostileFill, fragment.Context{Target: "postgres", Kind: gaps.Check, Columns: []string{"stopno"}}); err == nil {
		t.Fatal("the grammar accepts the hostile fill; pick another")
	}
	hostile := ungrammaticalProgram(t, req.SourceCatalog, req.Names.Profile, program, fills)
	if !strings.Contains(hostile.script(), hostileFill) {
		t.Fatal("the hostile fill is not in the program")
	}
	names, err := FreezeNames(req.SourceCatalog, req.Names.Profile, hostile.names)
	if err != nil {
		t.Fatal(err)
	}
	req.program, req.Script, req.Names = &hostile, hostile.script(), names
	if session, _, err := factory.Open(t.Context(), req); err == nil || session != nil {
		t.Fatal("a program carrying a refused fill was opened")
	}
	if targetDB.lock || len(targetDB.ddl) != 0 {
		t.Fatalf("a refused fill reached the database: %v", targetDB.ddl)
	}
}

// Read-back at a gap site ignores the expression but still requires the
// default to exist and the check to exist with its state; every other
// site compares as before.
func TestCompareScratchCatalogExemptsOnlyExpressions(t *testing.T) {
	source := hybridRoutes("postgres", "carrier", false)
	names, err := FreezeNames(source, EngineProfile{Engine: "postgres", Version: fixtureVersion("postgres")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := hybridAdmission(source)
	if err != nil || len(admitted) != 2 {
		t.Fatalf("admission: %v, %d sites", err, len(admitted))
	}
	edit := func(change func(route, stop *Table)) Catalog {
		c := cloneCatalog(source)
		change(&c.Tables[tableIndex(&c, "route")], &c.Tables[tableIndex(&c, "stop")])
		return c
	}
	checkAt := func(stop *Table) *CatalogObject {
		return &stop.Objects[slices.IndexFunc(stop.Objects, func(o CatalogObject) bool { return o.Kind == CheckObject })]
	}
	otherExpressions := edit(func(route, stop *Table) {
		route.ColumnFacts[1].Default = "abs(2)"
		checkAt(stop).Definition = "abs(stopno) > 1"
	})
	if build, err := compareScratchCatalog(source, otherExpressions, names, false, admitted); err != nil || build.Fidelity != FidelityPass {
		t.Fatalf("other expressions at gap sites: %v, %+v", err, build)
	}
	// Without admission the comparator cannot normalize these expressions
	// at all, and fails closed.
	if build, err := compareScratchCatalog(source, otherExpressions, names, false, nil); err == nil && build.Fidelity == FidelityPass {
		t.Fatal("without admission, other expressions compared equal")
	}
	differences := map[string]Catalog{
		"default dropped": edit(func(route, _ *Table) { route.ColumnFacts[1].HasDefault, route.ColumnFacts[1].Default = false, "" }),
		"check dropped": edit(func(_, stop *Table) {
			stop.Objects = slices.DeleteFunc(stop.Objects, func(o CatalogObject) bool { return o.Kind == CheckObject })
		}),
		"check disabled":    edit(func(_, stop *Table) { checkAt(stop).Enabled = false }),
		"check untrusted":   edit(func(_, stop *Table) { checkAt(stop).Trusted = false }),
		"check renamed":     edit(func(_, stop *Table) { checkAt(stop).Name = "ck_other" }),
		"other column null": edit(func(_, stop *Table) { stop.ColumnFacts[2].Nullable = !stop.ColumnFacts[2].Nullable }),
	}
	for name, actual := range differences {
		if build, err := compareScratchCatalog(source, actual, names, false, admitted); err != nil || build.Fidelity != FidelityDifference {
			t.Errorf("%s: %v, %+v", name, err, build)
		}
	}
}
