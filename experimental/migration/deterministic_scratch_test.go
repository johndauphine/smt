package migration

// End-to-end tests for deterministic candidates (decision 6 of
// docs/hybrid-ai-migration-plan.md): Verify renders SMT's own program from
// the checked catalog, the native scratch factory renders it again and runs
// its statements in place of a grammar-checked script, cleanup retires what
// the lease created, and replay re-renders and compares the saved bytes.
// The native factory runs against the in-memory fake database of
// scratch_factory_test.go.

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	gomssql "github.com/microsoft/go-mssqldb"
)

// deterministicVerify runs Verify with the deterministic author for one
// pair on a fresh native fixture.
func deterministicVerify(t *testing.T, source, target string, identity bool, prepare func(*fakeScratchDB)) (Result, error, *nativeScratch, *fakeScratchDB, Catalog) {
	t.Helper()
	factory, sourceDB, targetDB, _ := scratchFixture(t, source, target, identity)
	if prepare != nil {
		prepare(targetDB)
	}
	catalog := syntheticRoutes(source, "carrier", identity)
	result, err := Verify(t.Context(), VerifyRequest{
		Request: Request{RunID: source + "_" + target + "_deterministic", SourceEngine: source, TargetEngine: target,
			TargetProfile: EngineProfile{Engine: target, Version: fixtureVersion(target)},
			Scope:         Scope{Required: []Operation{Insert}}},
		CandidateAuthor: DeterministicAuthor,
	}, VerifyDependencies{
		TestAuthor: scratchFixtureModel(func(ModelRequest) (string, error) { return nativeRoutesCases, nil }),
		Source:     scratchFixtureCatalog{catalog}, Scratch: factory, Artifacts: &MemoryArtifacts{},
	})
	if sourceDB.lock || len(sourceDB.created) != 0 {
		t.Fatalf("source scratch was not released: %+v", sourceDB.created)
	}
	return result, err, factory, targetDB, catalog
}

func TestVerifyRunsDeterministicProgramInNativeScratch(t *testing.T) {
	pairs := []struct {
		source, target string
		identity       bool
	}{
		{"mssql", "postgres", true},
		{"postgres", "mssql", true},
		{"mssql", "mysql", false}, // MySQL rebuilds the child table on ADD FOREIGN KEY
	}
	for _, pair := range pairs {
		t.Run(pair.source+"_to_"+pair.target, func(t *testing.T) {
			result, err, factory, targetDB, catalog := deterministicVerify(t, pair.source, pair.target, pair.identity, func(d *fakeScratchDB) {
				d.rebuildOnAlter = d.trust.Resource.Engine == "mysql"
			})
			b, r := result.Bundle, result.Bundle.Report
			if err != nil || len(r.Attempts) != 1 || r.DDLCalls != 0 || r.CandidateAuthor != DeterministicAuthor {
				t.Fatalf("verify: %v, stop %s, attempts %d, ddl calls %d", err, r.Stop, len(r.Attempts), r.DDLCalls)
			}
			program, err := renderDeterministicProgram(catalog, b.TargetNames.Profile)
			if err != nil || r.Attempts[0].Script != program.script() || !slices.Equal(b.TargetNames.Names, program.names) {
				t.Fatalf("saved candidate is not the rendered program: %v", err)
			}
			if b.Renderer == nil || *b.Renderer != currentRendererRecord(pair.source, pair.target) || b.Version != BundleVersion {
				t.Fatalf("renderer record = %+v, bundle version %d", b.Renderer, b.Version)
			}
			// Every statement ran with its exact bytes, including the
			// foreign key added after both tables.
			for _, statement := range program.statements {
				if !slices.Contains(targetDB.ddl, statement.sql) {
					t.Errorf("statement did not run byte for byte: %s", statement.sql)
				}
			}
			if !slices.ContainsFunc(targetDB.ddl, func(sql string) bool { return strings.HasPrefix(sql, "ALTER TABLE ") }) {
				t.Error("no foreign key statement ran")
			}
			if len(targetDB.created) != 0 || targetDB.lock || factory.target.quarantined {
				t.Fatalf("target scratch not retired: created %v, lock %t, quarantined %t", targetDB.created, targetDB.lock, factory.target.quarantined)
			}
		})
	}
}

// A statement that changes another table's MySQL identity breaks the
// identity rule: the build stops, nothing is dropped, and the slot is
// quarantined.
func TestDeterministicProgramQuarantinesUnexpectedMySQLIdentityChange(t *testing.T) {
	result, err, factory, targetDB, _ := deterministicVerify(t, "mssql", "mysql", false, func(d *fakeScratchDB) {
		d.alterTouchesOther = true
	})
	if err == nil || result.Bundle.Report.Outcome != Blocked {
		t.Fatalf("identity change accepted: %v, outcome %s", err, result.Bundle.Report.Outcome)
	}
	if !factory.target.quarantined || len(targetDB.created) == 0 {
		t.Fatalf("slot not quarantined or unknown tables dropped: quarantined %t, created %v", factory.target.quarantined, targetDB.created)
	}
}

// A database refusal of one program statement is a rejection, reported
// with the statement, whatever its code, once the lease's tables are
// confirmed unchanged: the tables created so far are dropped and the slot
// stays usable. A refusal that can mean the session was lost, or one after
// which a table changed, is uncertain and quarantines the slot.
func TestDeterministicProgramRejectionPath(t *testing.T) {
	cases := []struct {
		name, source, target string
		err                  error
		replace, rejected    bool
		first, lockLost      bool
	}{
		{"postgres operator missing", "mssql", "postgres", &pgconn.PgError{Code: "42883"}, false, true, false, false},
		{"sql server index exists", "postgres", "mssql", gomssql.Error{Number: 1913, Class: 16}, false, true, false, false},
		{"mysql foreign key refused", "mssql", "mysql", &gomysql.MySQLError{Number: 3780}, false, true, false, false},
		{"postgres admin shutdown", "mssql", "postgres", &pgconn.PgError{Code: "57P01"}, false, false, false, false},
		{"sql server fatal severity", "postgres", "mssql", gomssql.Error{Number: 596, Class: 21}, false, false, false, false},
		{"mysql query interrupted", "mssql", "mysql", &gomysql.MySQLError{Number: 1317}, false, false, false, false},
		{"table replaced despite refusal", "mssql", "postgres", &pgconn.PgError{Code: "42883"}, true, false, false, false},
		{"mysql table replaced despite refusal", "mssql", "mysql", &gomysql.MySQLError{Number: 3780}, true, false, false, false},
		// Lock contention is the lab's condition, not a verdict on the
		// candidate, so it is never reported as a rejection.
		{"postgres lock not available", "mssql", "postgres", &pgconn.PgError{Code: "55P03"}, false, false, false, false},
		{"postgres deadlock", "mssql", "postgres", &pgconn.PgError{Code: "40P01"}, false, false, false, false},
		{"postgres transaction timeout", "mssql", "postgres", &pgconn.PgError{Code: "25P04"}, false, false, false, false},
		{"sql server lock timeout", "postgres", "mssql", gomssql.Error{Number: 1222, Class: 16}, false, false, false, false},
		{"sql server deadlock victim", "postgres", "mssql", gomssql.Error{Number: 1205, Class: 13}, false, false, false, false},
		{"mysql lock wait timeout", "mssql", "mysql", &gomysql.MySQLError{Number: 1205}, false, false, false, false},
		{"mysql deadlock", "mssql", "mysql", &gomysql.MySQLError{Number: 1213}, false, false, false, false},
		// A first statement leaves no table to re-read: the lease lock must
		// still be held for a rejection to be reported.
		{"first statement rejected", "mssql", "postgres", &pgconn.PgError{Code: "42601"}, false, true, true, false},
		{"first statement rejected, session lost", "mssql", "postgres", &pgconn.PgError{Code: "42601"}, false, false, true, true},
		{"later statement rejected, session lost", "postgres", "mssql", gomssql.Error{Number: 1913, Class: 16}, false, false, false, true},
		{"mysql statement rejected, session lost", "mssql", "mysql", &gomysql.MySQLError{Number: 3780}, false, false, false, true},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			result, _, factory, targetDB, _ := deterministicVerify(t, tt.source, tt.target, false, func(d *fakeScratchDB) {
				if tt.first {
					d.rejectFirstCreate = tt.err
				} else {
					d.rejectAlter, d.replaceOnReject = tt.err, tt.replace
				}
				d.lockLostOnReject = tt.lockLost
			})
			r := result.Bundle.Report
			if !tt.rejected {
				// Cleanup may still drop tables whose identity it confirms,
				// but the outcome is never reported as a rejection and the
				// slot is quarantined for the administrator.
				reported := slices.ContainsFunc(r.Attempts, func(a Attempt) bool { return a.Build.Fidelity == BuildRejected })
				if !factory.target.quarantined || reported {
					t.Fatalf("uncertain outcome: quarantined %t, reported as rejection %t, stop %s", factory.target.quarantined, reported, r.Stop)
				}
				return
			}
			if len(r.Attempts) != 1 || r.Attempts[0].Build.Fidelity != BuildRejected ||
				!strings.HasPrefix(r.Attempts[0].Build.Detail, "statement ") {
				t.Fatalf("rejection not reported: stop %s, attempts %+v", r.Stop, r.Attempts)
			}
			if len(targetDB.created) != 0 || targetDB.lock || factory.target.quarantined {
				t.Fatalf("rejected program not retired: created %v, lock %t, quarantined %t", targetDB.created, targetDB.lock, factory.target.quarantined)
			}
		})
	}
}

// The native factory renders the program again and refuses, before taking
// a lease, any request whose script, program or names disagree with it.
func TestNativeScratchRefusesMismatchedProgram(t *testing.T) {
	factory, _, targetDB, _ := scratchFixture(t, "mssql", "postgres", true)
	catalog := syntheticRoutes("mssql", "carrier", true)
	program, err := renderDeterministicProgram(catalog, EngineProfile{Engine: "postgres", Version: fixtureVersion("postgres")})
	if err != nil {
		t.Fatal(err)
	}
	names, err := FreezeNames(catalog, EngineProfile{Engine: "postgres", Version: fixtureVersion("postgres")}, program.names)
	if err != nil {
		t.Fatal(err)
	}
	other := program
	other.statements = slices.Clone(program.statements)
	other.statements[0].sql += " "
	renamed := cloneNames(names)
	renamed.Names[0].Physical = "elsewhere"
	cases := map[string]ScratchRequest{
		"edited script":  {Script: program.script() + "\n", program: &program, Names: names},
		"edited program": {Script: program.script(), program: &other, Names: names},
		"other names":    {Script: program.script(), program: &program, Names: renamed},
		"source side":    {Script: program.script(), program: &program, Names: names, Side: SourceSide},
	}
	for name, req := range cases {
		if req.Side == "" {
			req.Side = TargetSide
		}
		req.Engine, req.SourceCatalog = "postgres", catalog
		if req.Side == SourceSide {
			req.Engine = "mssql"
		}
		session, _, err := factory.Open(t.Context(), req)
		if err == nil || session != nil {
			t.Errorf("%s: program accepted", name)
		}
	}
	if targetDB.lock || len(targetDB.ddl) != 0 {
		t.Fatalf("a refused program reached the database: %v", targetDB.ddl)
	}
}

// Replay re-renders a deterministic candidate from the bundle's catalog and
// runs it only if the saved bytes, renderer record and version all match.
func TestReplayReRendersDeterministicCandidate(t *testing.T) {
	// Without an identity column the renderer's output matches the source
	// structurally, so Verify selects its candidate and replay is possible.
	result, err, _, _, _ := deterministicVerify(t, "mssql", "postgres", false, nil)
	if err != nil || result.Bundle.Report.Selected == nil {
		t.Fatalf("verify did not select its candidate: %v, stop %s", err, result.Bundle.Report.Stop)
	}
	replay := func(b Bundle, digest string) (Result, error) {
		fresh, _, targetDB, _ := scratchFixture(t, "mssql", "postgres", false)
		out, err := Replay(t.Context(), "deterministic_replay", b, digest, ReplayDependencies{Scratch: fresh, Artifacts: &MemoryArtifacts{}})
		if err != nil && len(targetDB.ddl) != 0 {
			t.Errorf("refused replay executed target DDL: %v", targetDB.ddl)
		}
		return out, err
	}
	replayed, err := replay(result.Bundle, result.Digest)
	if err != nil || replayed.Bundle.Report.Outcome != result.Bundle.Report.Outcome || replayed.Bundle.Renderer == nil {
		t.Fatalf("replay: %v, outcome %s", err, replayed.Bundle.Report.Outcome)
	}

	// clone deep-copies a bundle through JSON, as Replay itself does.
	clone := func(edit func(*Bundle)) (Bundle, string) {
		raw, _ := json.Marshal(result.Bundle)
		var b Bundle
		if err := json.Unmarshal(raw, &b); err != nil {
			t.Fatal(err)
		}
		edit(&b)
		raw, _ = json.Marshal(b)
		return b, sha(string(raw))
	}
	tampered := map[string]struct {
		edit func(*Bundle)
		code string
	}{
		"edited script": {func(b *Bundle) {
			a := &b.Report.Attempts[*b.Report.Selected]
			a.Script += "\n"
			a.ScriptSHA = sha(a.Script)
			b.Report.Replay.Script, b.Report.Replay.ScriptSHA = a.Script, a.ScriptSHA
		}, "deterministic_program_changed"},
		"other renderer version":          {func(b *Bundle) { b.Renderer.Version = "0" }, "renderer_version_changed"},
		"other render option":             {func(b *Bundle) { b.Renderer.UnknownTypes = "text" }, "bundle_evidence_invalid"},
		"record removed":                  {func(b *Bundle) { b.Renderer = nil }, "bundle_evidence_invalid"},
		"record on an authored candidate": {func(b *Bundle) { b.Report.CandidateAuthor = "reviewed" }, "bundle_evidence_invalid"},
		"pre-renderer bundle version":     {func(b *Bundle) { b.Version = olderBundleVersion }, "bundle_evidence_invalid"},
	}
	// A version 4 bundle (renderer record, no hybrid fields) still replays.
	previous, previousDigest := clone(func(b *Bundle) { b.Version = previousBundleVersion })
	if _, err := replay(previous, previousDigest); err != nil {
		t.Errorf("version %d deterministic bundle no longer replays: %v", previousBundleVersion, err)
	}
	for name, tc := range tampered {
		b, digest := clone(tc.edit)
		_, err := replay(b, digest)
		var runErr *RunError
		if !errors.As(err, &runErr) || runErr.Code != tc.code {
			t.Errorf("%s: replay error %v, want %s", name, err, tc.code)
		}
	}
}

func TestVerifyRefusesDeterministicRequestsWithCallerInput(t *testing.T) {
	factory, _, targetDB, _ := scratchFixture(t, "mssql", "postgres", true)
	catalog := syntheticRoutes("mssql", "carrier", true)
	base := VerifyRequest{
		Request: Request{RunID: "deterministic_refusal", SourceEngine: "mssql", TargetEngine: "postgres",
			TargetProfile: EngineProfile{Engine: "postgres", Version: fixtureVersion("postgres")},
			Scope:         Scope{Required: []Operation{Insert}}},
		CandidateAuthor: DeterministicAuthor,
	}
	withScript, withNames := base, base
	withScript.Candidate = "CREATE TABLE x (a int)"
	withNames.TargetOverrides = []NameBinding{{"table", "route", "route", "elsewhere"}}
	for name, req := range map[string]VerifyRequest{"caller script": withScript, "caller names": withNames} {
		result, err := Verify(t.Context(), req, VerifyDependencies{
			TestAuthor: scratchFixtureModel(func(ModelRequest) (string, error) { return nativeRoutesCases, nil }),
			Source:     scratchFixtureCatalog{catalog}, Scratch: factory, Artifacts: &MemoryArtifacts{},
		})
		if err == nil || result.Bundle.Report.Stop != "invalid_verification_candidate" || result.Bundle.Report.CandidateAuthor != "" {
			t.Errorf("%s: accepted (%v, stop %s)", name, err, result.Bundle.Report.Stop)
		}
	}
	// A catalog that every earlier gate admits but the program rules refuse
	// stops before any scratch work. The workflow's disclosure gate already
	// refuses checks outside its closed grammar, so this uses a name rule:
	// MySQL's identity projection only matches table names of up to 48
	// characters.
	mysqlFactory, _, mysqlDB, _ := scratchFixture(t, "mssql", "mysql", false)
	long := syntheticRoutes("mssql", "carrier", false)
	long.Tables = slices.Clone(long.Tables)
	long.Tables[1].Name = strings.Repeat("s", 49)
	long.Description = describeCatalog(long)
	mysqlReq := base
	mysqlReq.TargetEngine, mysqlReq.TargetProfile = "mysql", EngineProfile{Engine: "mysql", Version: fixtureVersion("mysql")}
	result, err := Verify(t.Context(), mysqlReq, VerifyDependencies{
		TestAuthor: scratchFixtureModel(func(ModelRequest) (string, error) { return nativeRoutesCases, nil }),
		Source:     scratchFixtureCatalog{long}, Scratch: mysqlFactory, Artifacts: &MemoryArtifacts{},
	})
	if err == nil || result.Bundle.Report.Stop != "deterministic_program_refused" {
		t.Errorf("long MySQL table name: %v, stop %s", err, result.Bundle.Report.Stop)
	}
	if len(mysqlDB.ddl) != 0 {
		t.Fatalf("a refused program reached the target: %v", mysqlDB.ddl)
	}
	if len(targetDB.ddl) != 0 {
		t.Fatalf("refused requests reached the target: %v", targetDB.ddl)
	}
}

// protectedCatalog is a live-source reader that declares the server it
// reads, as the native metadata reader does, so the public NativeScratch
// can check the source is in its protection inventory.
type protectedCatalog struct {
	c        Catalog
	resource ResourceIdentity
	address  string
}

func (r protectedCatalog) ReadCatalog(context.Context) (Catalog, error) { return r.c, nil }
func (r protectedCatalog) SourceProtection() (ResourceIdentity, string) {
	return r.resource, r.address
}

// publicNativeScratch wraps a fresh fixture in the public NativeScratch the
// CLI constructs with NewNativeScratch, attested and with an inventory that
// protects the live source.
func publicNativeScratch(t *testing.T, source, target string, protected protectedCatalog) (*NativeScratch, ScratchPair, *fakeScratchDB) {
	t.Helper()
	runtime, sourceDB, targetDB, _ := scratchFixture(t, source, target, false)
	runtime.protection = sha("independent inventory")
	native := &NativeScratch{runner: runtime}
	native.inventory.Source.Resource = sourceDB.trust.Resource
	native.inventory.Protected = []ResourceIdentity{protected.resource}
	native.inventory.ProtectedAddresses = []string{protected.address}
	pair, err := native.Attest(t.Context())
	if err != nil {
		t.Fatalf("attest: %v", err)
	}
	return native, pair, targetDB
}

// The CLI and replay hand the workflow the public *NativeScratch, not the
// internal runner the other tests use. A deterministic program must run and
// replay through it end to end.
func TestDeterministicProgramThroughPublicNativeScratch(t *testing.T) {
	source := protectedCatalog{syntheticRoutes("mssql", "carrier", false),
		ResourceIdentity{"mssql", "deployment-source", "7", "carrier"}, "10.0.0.7:1433"}
	native, pair, targetDB := publicNativeScratch(t, "mssql", "postgres", source)
	route := ProviderRoute{Model: "synthetic", Endpoint: "http://127.0.0.1:1234"}
	result, err := Verify(t.Context(), VerifyRequest{
		Request: Request{RunID: "public_native_verify", SourceEngine: "mssql", TargetEngine: "postgres",
			TargetProfile: EngineProfile{Engine: "postgres", Version: fixtureVersion("postgres")},
			Scope:         Scope{Required: []Operation{Insert}},
			Preflight:     &Preflight{TestAuthor: route, SourceScratch: pair.Source, TargetScratch: pair.Target}},
		CandidateAuthor: DeterministicAuthor,
	}, VerifyDependencies{
		TestAuthor: scratchFixtureModel(func(ModelRequest) (string, error) { return nativeRoutesCases, nil }),
		Source:     source, Scratch: native, Artifacts: &MemoryArtifacts{},
	})
	r := result.Bundle.Report
	if err != nil || r.Selected == nil || r.Outcome != VerifiedForSuite || len(targetDB.ddl) == 0 {
		t.Fatalf("verify through NativeScratch: %v, stop %s, outcome %s", err, r.Stop, r.Outcome)
	}
	if _, err := VerifiedSQL(result.Bundle); err != nil {
		t.Fatalf("verified SQL unavailable: %v", err)
	}

	fresh, freshPair, freshTarget := publicNativeScratch(t, "mssql", "postgres", source)
	replayed, err := Replay(t.Context(), "public_native_replay", result.Bundle, result.Digest,
		ReplayDependencies{Labs: &freshPair, Scratch: fresh, Artifacts: &MemoryArtifacts{}})
	if err != nil || replayed.Bundle.Report.Outcome != VerifiedForSuite || len(freshTarget.ddl) == 0 {
		t.Fatalf("replay through NativeScratch: %v, stop %s, outcome %s", err, replayed.Bundle.Report.Stop, replayed.Bundle.Report.Outcome)
	}

	// A caller type, even one embedding NativeScratch, never receives a
	// program, and neither does an unconstructed NativeScratch.
	type embedded struct{ *NativeScratch }
	for name, factory := range map[string]ScratchFactory{"embedded": embedded{native}, "unconstructed": &NativeScratch{}, "nil": (*NativeScratch)(nil)} {
		if runsPrograms(factory) {
			t.Errorf("%s factory accepted for programs", name)
		}
	}
}
