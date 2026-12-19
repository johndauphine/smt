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
	refused := map[string]func(*Catalog){
		"check outside the grammar":  setCheck("abs(quantity) > 0 -- note"),
		"check on an unknown column": setCheck("abs(qty) > 0"),
		"default on a text column": func(c *Catalog) {
			col := column(c, "description")
			col.HasDefault, col.Default = true, "upper('x')"
		},
		"default inside the IR":   func(c *Catalog) { column(c, "quantity").Default = "1 + 1" },
		"default naming a column": func(c *Catalog) { column(c, "quantity").Default = "abs(line_no)" },
		"other catalog finding": func(c *Catalog) {
			c.Gaps = append(c.Gaps, CatalogGap{Reason: "unsupported_object", Table: "orders", Object: "trg"})
		},
	}
	for name, edit := range refused {
		c := hybridCommerce("mysql", edit)
		if _, err := hybridAdmission(c); err == nil {
			t.Errorf("%s: admitted", name)
		}
		if _, err := renderHybridProgram(c, EngineProfile{Engine: "postgres", Namespace: "lab"}, nil); err == nil {
			t.Errorf("%s: skeleton rendered", name)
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
// A MySQL source has no identity, as in the deterministic scratch tests:
// the fixture's identity is outside MySQL's source reproduction subset.
func hybridScratch(t *testing.T, source, target string) (*nativeScratch, *fakeScratchDB, *fakeScratchDB, ScratchRequest, deterministicProgram) {
	t.Helper()
	identity := source != "mysql"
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
			factory, _, targetDB, req, program := hybridScratch(t, pair[0], pair[1])
			if len(program.gaps) != 2 {
				t.Fatalf("program has %d gaps", len(program.gaps))
			}
			session, build, err := factory.Open(t.Context(), req)
			if err != nil || session == nil || build.Fidelity == BuildRejected {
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
	factory, _, targetDB, req, program := hybridScratch(t, "mssql", "postgres")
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
		"closed catalog": func(r *ScratchRequest) { r.SourceCatalog = syntheticRoutes("mssql", "carrier", true) },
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
			factory, sourceDB, _, req, _ := hybridScratch(t, source, pair[1])
			names, err := FreezeNames(req.SourceCatalog, EngineProfile{Engine: source, Version: fixtureVersion(source)}, nil)
			if err != nil {
				t.Fatal(err)
			}
			req = ScratchRequest{Side: SourceSide, Engine: source, SourceCatalog: req.SourceCatalog, Names: names, hybrid: true}
			session, build, err := factory.Open(t.Context(), req)
			if err != nil || session == nil || build.Fidelity == BuildRejected {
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

			// Without hybrid mode the same catalog stays refused.
			req.hybrid = false
			if session, _, err := factory.Open(t.Context(), req); err == nil || session != nil {
				t.Error("non-hybrid source copy accepted a hybrid catalog")
			}
		})
	}
}
