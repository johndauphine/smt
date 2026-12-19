package migration

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestSourceDDLScope(t *testing.T) {
	for _, engine := range []string{"postgres", "mssql", "mysql"} {
		t.Run(engine, func(t *testing.T) {
			const first = "CREATE TABLE docks (dock_id INT NOT NULL PRIMARY KEY, zone INT NOT NULL DEFAULT 7);"
			const next = "CREATE TABLE departures (departure_id BIGINT NOT NULL, dock_id INT NOT NULL, fare DECIMAL(12,2) NULL, CONSTRAINT pk_dep PRIMARY KEY (departure_id), CONSTRAINT fk_dep FOREIGN KEY (dock_id) REFERENCES docks(dock_id), CONSTRAINT fare_ck CHECK (fare >= 0));"
			sql := "-- demonstration\n  " + first + "\n-- another statement\r\n" + next + " -- end"
			inline := first + "CREATE TABLE refs (a INT REFERENCES docks(dock_id));"
			if (ValidateSourceDDL(engine, inline) == nil) != (engine != "mysql") {
				t.Fatal("unsafe or missing inline reference support")
			}
			if ValidateSourceDDL(engine, first+"-- note\nDELETE FROM docks;") == nil {
				t.Fatal("comment masked an unsafe statement")
			}
			p, err := parseSourceDDL(engine, sql)
			if err != nil || !slices.Equal(p.order, []string{"docks", "departures"}) || len(p.spans) != 2 {
				t.Fatal("local source schema refused", err)
			}
			for i, want := range []string{first, next} {
				span := p.spans[i]
				if sql[span.Start:span.End] != want {
					t.Fatal("changed statement bytes")
				}
			}
			for _, bad := range []string{"", "  ", first + "DROP TABLE docks;", first + "SELECT 1;", first + "/*! DROP TABLE docks */;", first + first,
				first + "CREATE TABLE Docks (id int);", "CREATE TABLE x.y (id int);", "CREATE TABLE foo (id int DEFAULT do_work());",
				first + "CREATE TABLE refs (a int, CONSTRAINT f FOREIGN KEY (a) REFERENCES outside(id));",
				first + "CREATE TABLE refs (a int, CONSTRAINT f FOREIGN KEY (a) REFERENCES docks(missing));",
				"CREATE TABLE x (y int, CONSTRAINT k PRIMARY KEY (missing));",
				"CREATE TABLE x (y int, CONSTRAINT k CHECK (missing=1));",
				"CREATE TABLE x (y int, y int);", "CREATE TABLE x (y int) AS SELECT 1;",
				"CREATE TABLE x (" + strings.Repeat("x", 64) + " int);", strings.Repeat(" ", MaxSourceDDLBytes+1)} {
				if ValidateSourceDDL(engine, bad) == nil {
					t.Fatalf("unsafe source admitted: %.110s", bad)
				}
			}
			err = ValidateSourceDDL(engine, first+"CREATE INDEX lookup_zone ON docks(zone);")
			if (err == nil) != (engine != "mysql") {
				t.Fatal("index policy mismatch", err)
			}
		})
	}
	if ValidateSourceDDL("invented", "CREATE TABLE x (id int);") == nil {
		t.Fatal("accepted unknown engine")
	}
}

func TestSourceDDLNativeWorkflow(t *testing.T) {
	for _, scenario := range []string{"verified", "invalid-input", "cleanup", "two-sources", "draft", "unattested"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			runtime, source, target, _ := scratchFixture(t, "mssql", "postgres", true)
			runtime.protection = sha("independent inventory")
			native := &NativeScratch{runner: runtime}
			native.inventory.Source.Resource = source.trust.Resource
			pair, err := native.Attest(ctx)
			if err != nil {
				t.Fatal(err)
			}
			profile := source.catalog.Profile
			profile.Namespace = ""
			names, err := FreezeNames(source.catalog, profile, nil)
			if err != nil {
				t.Fatal(err)
			}
			sql, err := renderSourceCopy(source.catalog, names)
			if err != nil {
				t.Fatal(err)
			}
			route := ProviderRoute{Model: "synthetic", Endpoint: "http://127.0.0.1:1234"}
			request := Request{RunID: "file_run", SourceDDL: sql, SourceEngine: "mssql", TargetEngine: "postgres", TargetProfile: EngineProfile{Engine: "postgres", Version: "16.5"}, Scope: Scope{Required: []Operation{Insert}}, Preflight: &Preflight{Translator: route, TestAuthor: route, SourceScratch: pair.Source, TargetScratch: pair.Target}}
			var roles []Role
			model := scratchFixtureModel(func(r ModelRequest) (string, error) {
				roles = append(roles, r.Role)
				if strings.Contains(r.SourceDescription, "CREATE TABLE") || !strings.Contains(r.SourceDescription, "routeid") {
					t.Fatal("expected catalog facts only")
				}
				if r.Role == TestAuthor {
					return nativeRoutesCases, nil
				}
				return strings.Replace(postgresRoutes, "BY DEFAULT", "ALWAYS", 1), nil
			})
			deps := Dependencies{Artifacts: &MemoryArtifacts{}, Scratch: native, TestAuthor: model, Translator: model}
			switch scenario {
			case "invalid-input":
				request.SourceDDL += " DROP TABLE route;"
			case "two-sources":
				deps.Source = scratchFixtureCatalog{source.catalog}
			case "draft":
				request.Draft = true
			case "cleanup":
				source.failDrop = true
			case "unattested":
				native.attested = nil
			}
			result, err := Plan(ctx, request, deps)
			if scenario != "verified" {
				if err == nil || len(roles) != 0 || len(target.ddl) != 0 || (scenario != "cleanup" && len(source.ddl) != 0) {
					t.Fatal("invalid file rehearsal reached a model or database", scenario, err, roles)
				}
				if scenario == "cleanup" && (!runtime.source.quarantined || result.Bundle.Report.Stop != "source_ddl_cleanup_unconfirmed") {
					t.Fatal("failed cleanup did not quarantine")
				}
				return
			}
			if err != nil || result.Bundle.Report.Outcome != VerifiedForSuite || !slices.Equal(roles, []Role{TestAuthor, Translator}) ||
				result.Bundle.Catalog.Provenance != "source_ddl_sha256:"+sha(sql) || len(source.created)+len(target.created) != 0 || source.lock || target.lock {
				t.Fatalf("file workflow: %v, outcome %s, stop %s, roles %v", err, result.Bundle.Report.Outcome, result.Bundle.Report.Stop, roles)
			}
		})
	}
}

func TestNativeBindingsAndSecondaryIndexes(t *testing.T) {
	for _, cell := range QualificationMatrix() {
		t.Run(cell.Source+"_to_"+cell.Target, func(t *testing.T) {
			indexed := func(engine string) Catalog {
				c := commerceCatalog(engine, "lab")
				v := &c.Tables[0]
				v.Objects = append(v.Objects, CatalogObject{Kind: IndexObject, Name: "ix_credit", Enabled: true, Trusted: true, Columns: []string{"credit_limit", "account_no"}, Desc: []bool{true, false}})
				*v = normalizeTable(*v)
				c.Description = describeCatalog(c)
				return c
			}
			src, dst := indexed(cell.Source), indexed(cell.Target)
			profile := dst.Profile
			profile.Namespace = ""
			names, err := FreezeNames(src, profile, nil)
			if err != nil {
				t.Fatal(err)
			}
			sql := commerceDDL(t, dst)
			if err := ValidateSourceDDL(dst.Engine, sql); err != nil {
				t.Fatal(err)
			}
			program, err := parseScratchDDL(ValidationRequest{Catalog: src, Names: names, Script: sql})
			if err != nil || dst.Engine == "mysql" && !allowedMySQLProgram(program) {
				t.Fatal("native binding failed", err)
			}
			build, err := compareScratchCatalog(src, dst, names, src.Engine != dst.Engine, nil)
			if err != nil || build.Fidelity != FidelityPass {
				t.Fatal(err, build.Detail)
			}
			if _, err := parseScratchDDL(ValidationRequest{Catalog: src, Names: names, Script: strings.Replace(sql, "ix_credit", "ix_undeclared", 1)}); err == nil {
				t.Fatal("unbound index admitted")
			}
			dst.Tables[0].Objects[0].Desc = nil
			if build, err := compareScratchCatalog(src, dst, names, src.Engine != dst.Engine, nil); err != nil || build.Fidelity != FidelityDifference {
				t.Fatal("index sort order was not checked", err)
			}
		})
	}
}

func TestFileTableClausesAndSessionSettings(t *testing.T) {
	for _, engine := range []string{"mysql", "postgres", "mssql"} {
		local := "CREATE TABLE local_items (code INT NOT NULL, site INT NOT NULL, PRIMARY KEY (code,site), UNIQUE(site), CHECK (code > 0));"
		if err := ValidateSourceDDL(engine, local); err != nil {
			t.Fatal(err)
		}
		for _, invalid := range []string{"PRIMARY KEY(bad)", "INDEX bad(code) USING HASH", "INDEX bad (missing)", "INDEX bad(code), INDEX bad(code)", "FOREIGN KEY(code) REFERENCES outside(id)"} {
			if ValidateSourceDDL(engine, "CREATE TABLE local_items (code INT, "+invalid+");") == nil {
				t.Fatalf("accepted %s", invalid)
			}
		}
	}
	settings := sqlServerCatalogSettings()
	if !slices.Contains(settings, "SET ARITHABORT ON") {
		t.Fatal("metadata driver default differs from scratch")
	}
	slot := scratchSlotTrust{Resource: ResourceIdentity{Engine: "mssql"}}
	if !slices.Equal(scratchDialectSQL(slot).setup[1:], settings) {
		t.Fatal("scratch and metadata sessions disagree")
	}
}

// These operator inputs are independent of the translator. Confirm the
// ordinary file grammar retains the full relationship graph on all engines.
func TestSurveySourceFiles(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql", "mssql"} {
		t.Run(engine, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join("..", "..", "testdata", "survey", engine+".sql"))
			if err != nil {
				t.Fatal(err)
			}
			parsed, err := parseSourceDDL(engine, string(data))
			if err != nil {
				t.Fatal(err)
			}
			var fields, foreign, objects int
			created := map[string]bool{}
			for _, name := range parsed.order {
				table := parsed.tables[name]
				fields += len(table.columns)
				objects += len(table.objects)
				foreign += len(table.dependencies)
				for _, parent := range table.dependencies {
					if !created[parent] {
						t.Fatalf("out-of-order relationship %s to %s", name, parent)
					}
				}
				created[name] = true
			}
			if len(created) != 15 || fields != 179 || foreign != 24 || objects != 15+24+10+13+24 {
				t.Fatal("incomplete survey", len(created), fields, foreign, objects)
			}
		})
	}
}

func TestSourceDDLUninitializedScratchFailsClosed(t *testing.T) {
	for _, scratch := range []*NativeScratch{nil, {}} {
		result, err := Plan(t.Context(), Request{RunID: "missing_scratch", SourceEngine: "postgres", TargetEngine: "mysql", SourceDDL: "CREATE TABLE sample (id INT);"}, Dependencies{Scratch: scratch})
		if err == nil || result.Bundle.Report.Outcome != Blocked || result.Bundle.Report.Stop != "native_scratch_requires_attested_protection" {
			t.Fatal("unconfigured native adapter did not fail closed", err, result.Bundle.Report.Stop)
		}
	}
}
