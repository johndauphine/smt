package migration

// These catalogs mimic native read-back, including the deparsers' literal
// delimiters. A shared insert verdict must still detect changes to storage,
// declarations, constraints and the evidence behind it.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func sharedFixture(engine, check string) Catalog {
	c := checkedCatalog(engine, check)
	switch engine {
	case "mysql":
		c.Settings = []Setting{{"time_zone", "+00:00"}, {"auto_increment_increment", "1"}, {"auto_increment_offset", "1"}}
	case "postgres":
		c.Settings = []Setting{{"lc_collate", "en_US.utf8"}, {"server_encoding", "UTF8"}, {"timezone", "UTC"}}
	}
	c.Description = describeCatalog(c)
	return c
}

func sharedNames(t *testing.T, c Catalog, engine string) NameMap {
	t.Helper()
	p := EngineProfile{Engine: engine, Version: fixtureVersion(engine), SharedInserts: true}
	program, err := renderHybridProgram(c, p, map[string]string{})
	if err != nil {
		t.Fatal(err)
	}
	names, err := FreezeNames(c, p, program.names)
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func assertSharedBuild(t *testing.T, c, seen Catalog, names NameMap, pass bool) {
	t.Helper()
	seen.Gaps = append(seen.Gaps, assessFacts(seen)...)
	before := jsonDigest(seen)
	got, err := compareScratchCatalog(c, seen, names, true, nil)
	if err != nil || (got.Fidelity == FidelityPass) != pass || jsonDigest(seen) != before {
		t.Fatalf("read-back %+v %v (want pass %t)", got, err, pass)
	}
}

// A shared-domain failure is structural. Opening a second session or
// trying the test writes can obscure which catalog check failed.
type sharedMismatch struct {
	opened, observed, closed int
	closeErr                 error
}

func (*sharedMismatch) Validate(context.Context, ValidationRequest) (bool, error) { return true, nil }

func (s *sharedMismatch) Open(context.Context, ScratchRequest) (ScratchSession, Build, error) {
	s.opened++
	return s, Build{Fidelity: FidelityDifference, CatalogKey: "different", Detail: "invalid shared projection"}, nil
}

func (s *sharedMismatch) Observe(context.Context, FrozenCase) ([]StepObservation, error) {
	s.observed++
	return nil, errors.New("must refuse before observation")
}

func (s *sharedMismatch) Close(context.Context) error {
	s.closed++
	return s.closeErr
}

func TestSharedMismatchStopsBeforeWrites(t *testing.T) {
	for _, writes := range []bool{false, true} {
		names := NameMap{Profile: EngineProfile{Engine: "mysql", SharedInserts: !writes, SharedWrites: writes}}
		test := FrozenCase{Case: Case{ID: "steps", Steps: []Action{{Op: Insert}, {Op: Insert}}}}
		for _, cleanup := range []error{nil, errors.New("uncertain")} {
			s := &sharedMismatch{closeErr: cleanup}
			a, err := evaluateAttempt(t.Context(), s, names, Catalog{}, []FrozenCase{test, test}, make([]ReferenceResult, 2), "candidate", nil)
			if s.opened != 1 || s.observed != 0 || s.closed != 1 || len(a.Cases) != 0 || a.Build.Detail != "invalid shared projection" {
				t.Fatalf("shared writes=%t: unexpected sessions %+v, attempt %+v", writes, s, a)
			}
			if cleanup != nil {
				var stop *RunError
				if !errors.As(err, &stop) || stop.Stage != StageCleanup {
					t.Fatalf("cleanup failure lost: %v", err)
				}
			} else if err != nil || a.Stage != StageStructure || a.Issue != "target_catalog_differs" {
				t.Fatalf("lost structural verdict: %+v %v", a, err)
			}
		}
	}
}

func TestSharedBinaryStorageBudgets(t *testing.T) {
	c := Catalog{Engine: "mysql", Tables: []Table{{Name: "items",
		Objects: []CatalogObject{{Kind: PrimaryObject, Name: "pk", Columns: []string{"code"}}}}}}
	tbl := &c.Tables[0]
	for _, n := range []int64{900, 901, 1000} {
		tbl.ColumnFacts = []ColumnFact{{Name: "code", NativeType: fmt.Sprintf("varbinary(%d)", n), Length: pointer(n)}}
		if pairDomainsAllowed(c, "mssql", true) != (n == 900) {
			t.Errorf("incorrect SQL Server binary key budget for %d bytes", n)
		}
	}
	c.Engine = "mssql"
	tbl.Objects[0].Kind = ForeignObject
	for _, n := range []int64{3072, 3073} {
		tbl.ColumnFacts = []ColumnFact{{Name: "code", NativeType: "varbinary", Length: pointer(n)}}
		if pairDomainsAllowed(c, "mysql", true) != (n == 3072) {
			t.Errorf("incorrect MySQL binary foreign key budget for %d bytes", n)
		}
	}
	tbl.Objects, tbl.ColumnFacts = nil, nil
	for i := range 9 {
		tbl.ColumnFacts = append(tbl.ColumnFacts, ColumnFact{Name: fmt.Sprintf("col%d", i), NativeType: "varbinary", Length: pointer(8000)})
		if pairDomainsAllowed(c, "mysql", true) != (i < 7) {
			t.Errorf("incorrect row budget for %d binary columns", i+1)
		}
	}
	if !pairDomainsAllowed(c, "mssql", true) {
		t.Error("same-engine row should use native budget")
	}
}

func TestSharedEmailReadback(t *testing.T) {
	c := sharedFixture("postgres", emailCheck)
	for _, dst := range []string{"mysql", "mssql"} {
		t.Run(dst, func(t *testing.T) {
			names := sharedNames(t, c, dst)
			raw := "([label] like '_%@_%._%' AND NOT [label] like '%@%@%' AND NOT [label] like '%[ \t]%')"
			if dst == "mysql" {
				raw = "regexp_like(\x60label\x60,_utf8mb4\\'" + emailPOSIX + "\\')"
			}
			seen := sharedFixture(dst, raw)
			seen.Tables[0].ColumnFacts[0].Collation = sharedCollation(dst, "other:default")
			assertSharedBuild(t, c, seen, names, true)
			for _, edit := range []func(*Catalog){
				func(a *Catalog) { a.Tables[0].ColumnFacts[0].Collation = sharedCollation(dst, "unknown_ci") },
				func(a *Catalog) { a.Tables[0].Objects[0].Definition = strings.Replace(raw, "label", "other", 1) },
				func(a *Catalog) { a.Tables[0].Objects[0].Definition = raw + " OR 1=1" },
				func(a *Catalog) {
					a.Tables[0].Objects[0].Definition = strings.ReplaceAll(strings.ReplaceAll(raw, "%@%@%", "%@%"), "[.]", ".")
				},
				func(a *Catalog) { a.Tables[0].Objects[0].Trusted = false },
				func(a *Catalog) { a.Gaps = []CatalogGap{{"items", "label", "unrecognized_driver_finding"}} },
			} {
				a := cloneCatalog(seen)
				edit(&a)
				assertSharedBuild(t, c, a, names, false)
			}
		})
	}
}

func TestSharedInsertScopeAndEvidence(t *testing.T) {
	c := sharedFixture("postgres", emailCheck)
	target := sharedNames(t, c, "mysql")
	if typedPairAllowed(c, "mysql") || !targetPairAllowed(c, target.Profile, []Operation{Insert}) || targetPairAllowed(c, target.Profile, []Operation{Insert, Update}) {
		t.Fatal("scope escaped insert-only hybrid")
	}
	if _, err := renderDeterministicProgram(c, target.Profile); err == nil {
		t.Fatal("projected deterministic candidate")
	}
	b := Bundle{Catalog: c, Hybrid: true, TargetNames: target, Report: Report{Required: []Operation{Insert}, Limitations: sharedLimits(c, "mysql")}}
	if !validSharedEvidence(b) {
		t.Fatal("valid scope refused")
	}
	b.Hybrid = false
	if validSharedEvidence(b) {
		t.Fatal("allowed whole-script scope")
	}
	b.Hybrid = true
	b.Report.Limitations = b.Report.Limitations[:1]
	if validSharedEvidence(b) {
		t.Fatal("partial limitation record accepted")
	}
	c.Settings[0].Value = "unqualified"
	if len(sharedLimits(c, "mysql")) != 0 {
		t.Fatal("unknown locale accepted")
	}
}

func TestSharedProjectionDeclarations(t *testing.T) {
	for _, tc := range []struct {
		source, target             string
		shape                      typedShape
		declaration, def, expected string
	}{
		{"mssql", "mysql", typedShape{kind: OffsetTimestamp, timeScale: 7}, "timestamp:local_timestamp(0,6)", "clock:instant", "clock:now"},
		{"mssql", "postgres", typedShape{kind: Time, timeScale: 7}, "time(0,6)", "", ""},
		{"postgres", "mysql", typedShape{kind: Text, special: "text[]"}, "json:text(0,0)", "text[]:{}", "empty:array"},
		{"postgres", "mysql", typedShape{kind: Text, special: "jsonb"}, "json:text(0,0)", "jsonb:{}", "empty:object"},
		{"mysql", "mssql", typedShape{kind: Text, special: "enum", length: 12}, "text(12,0)", "enum:full_time", "text:full_time"},
		{"mysql", "postgres", typedShape{kind: Number, special: "float"}, "real:number(0,0)", "", ""},
		{"mssql", "postgres", typedShape{kind: Number, special: "float"}, "double precision:number(0,0)", "", ""},
	} {
		w := comparisonColumn{HasDefault: tc.def != "", Default: tc.def}
		projectSharedType(tc.source, tc.target, tc.shape, &w)
		if w.TypedDeclaration != tc.declaration || w.Default != tc.expected {
			t.Errorf("%+v got %+v", tc, w)
		}
	}
}

func TestSharedIdentityAndForeignSupportIndex(t *testing.T) {
	col := ColumnFact{Name: "id", NativeType: "integer", Identity: &IdentityFact{Mode: "by_default", Min: "1", Max: "2147483647", Seed: "1", Increment: "1", Cache: "1"}}
	if !sharedColumnAllowed("postgres", col, typedShape{}, false) {
		t.Fatal("ordinary identity rejected")
	}
	col.Identity.Cache = "2"
	if sharedColumnAllowed("postgres", col, typedShape{}, false) {
		t.Fatal("generator options discarded")
	}
	fk := CatalogObject{Name: "ref", Kind: ForeignObject, Columns: []string{"parent_id"}}
	idx := CatalogObject{Name: "ref", Kind: IndexObject, Definition: "BTREE", Columns: slices.Clone(fk.Columns), Enabled: true, Trusted: true}
	table := Table{Name: "child", Objects: []CatalogObject{fk, idx}}
	if !implicitForeignIndex(table, idx, NameMap{}) {
		t.Fatal("missing support index")
	}
	for _, edit := range []func(*CatalogObject){
		func(o *CatalogObject) { o.Name = "extra" },
		func(o *CatalogObject) { o.Kind = UniqueIndexObject },
		func(o *CatalogObject) { o.Columns = []string{"other"} },
		func(o *CatalogObject) { o.Desc = []bool{true} },
	} {
		other := idx
		edit(&other)
		if implicitForeignIndex(table, other, NameMap{}) {
			t.Fatalf("ignored explicit index %+v", other)
		}
	}
}

func TestSharedCheckDirections(t *testing.T) {
	checks := map[string]string{
		"postgres": "CHECK (((label)::text = upper((label)::text)))",
		"mssql":    "([label]=upper([label]))",
		"mysql":    "(label = upper(label))",
	}
	for _, src := range programEngines {
		for _, dst := range programEngines {
			if src == dst {
				continue
			}
			t.Run(src+"-"+dst, func(t *testing.T) {
				source := sharedFixture(src, checks[src])
				seen := sharedFixture(dst, checks[dst])
				seen.Tables[0].ColumnFacts[0].Collation = sharedCollation(dst, source.Tables[0].ColumnFacts[0].Collation)
				names := sharedNames(t, source, dst)
				assertSharedBuild(t, source, seen, names, true)
				wrong := cloneCatalog(seen)
				wrong.Tables[0].Objects[0].Definition = strings.Replace(checks[dst], "upper", "lower", 1)
				assertSharedBuild(t, source, wrong, names, false)
				if dst != "mssql" {
					seen.Settings = nil
					assertSharedBuild(t, source, seen, names, false)
				}
			})
		}
	}
}
