package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/johndauphine/smt/experimental/migration"
	"github.com/johndauphine/smt/internal/config"
	"github.com/johndauphine/smt/internal/logging"
	"github.com/johndauphine/smt/internal/secrets"
	"github.com/urfave/cli/v2"
)

const createRoutingYAML = `
source: {type: mssql, host: source.invalid, database: development, password: "${file:/unavailable/source}"}
target: {type: postgres}
ai_migration:
  provider: named
  test_author: {provider: tester, reasoning: low}
  scratch: {source: first, target: second}
  connections:
    first: {type: mssql, host: scratch-source.invalid, database: lab, user: author, password: "${env:SMT_TEST_UNUSED_SOURCE}"}
    second: {type: postgres, host: scratch-target.invalid, database: lab, user: writer, password: "${env:SMT_TEST_UNUSED_TARGET}"}
`

type testModel func(context.Context, migration.ModelRequest) (migration.ModelResponse, error)

func (f testModel) Generate(ctx context.Context, r migration.ModelRequest) (migration.ModelResponse, error) {
	return f(ctx, r)
}

type testCatalog struct{}

func (testCatalog) ReadCatalog(context.Context) (migration.Catalog, error) {
	return migration.Catalog{Engine: "mssql", Provenance: "fixture", Description: "synthetic description",
		Tables: []migration.Table{{Name: "tab", Columns: []string{"id"}}}}, nil
}

type draftValidator struct{ t *testing.T }

func (v draftValidator) Validate(_ context.Context, req migration.ValidationRequest) (bool, error) {
	if req.Names.Profile.Engine != "postgres" || req.Script != "synthetic script" {
		v.t.Fatal("incorrect draft validation input")
	}
	return true, nil
}

func (v draftValidator) Open(context.Context, migration.ScratchRequest) (migration.ScratchSession, migration.Build, error) {
	v.t.Fatal("draft opened scratch")
	return nil, migration.Build{}, nil
}

func runAICommandTest(t *testing.T, raw string, backend *aiCreateBackend, flags ...string) (string, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	var writer bytes.Buffer
	app := &cli.App{Flags: globalFlags(), Commands: []*cli.Command{createCommandWith(backend)}, Writer: &writer, ErrWriter: &writer,
		ExitErrHandler: func(*cli.Context, error) {}}
	args := append([]string{"smt", "-c", path, "create"}, flags...)
	err := app.RunContext(t.Context(), args)
	return writer.String(), err
}

func TestSuggestedPreviewDeprecation(t *testing.T) {
	// A broken config proves that both the warning and the refusal happen
	// before the CLI attempts to open a connection or resolve a provider.
	for _, flags := range [][]string{{"--apply-suggested", "--apply"}, {"--apply", "--generation", "deterministic", "--apply-suggested"}} {
		_, err := runAICommandTest(t, "invalid: [", nil, flags...)
		if err == nil || !strings.Contains(err.Error(), "--apply-suggested cannot be combined with --apply") {
			t.Errorf("flags %v reached config loading: %v", flags, err)
		}
	}
	output, _ := runAICommandTest(t, "invalid: [", nil, "--apply-suggested")
	if !strings.Contains(output, "deprecated") || !strings.Contains(output, "--generation hybrid") {
		t.Errorf("missing preview warning: %q", output)
	}
}

func TestAICreateRefusesBeforeCredentialsOrPools(t *testing.T) {
	for _, tt := range []struct {
		name  string
		raw   string
		flags []string
		want  string
	}{
		{"draft apply without AI", "", []string{"--draft-only", "--apply"}, "cannot be combined"},
		{"auto no scratch", strings.Split(createRoutingYAML, "  scratch:")[0], nil, "both scratch"},
		{"auto draft needs whole-script mode", createRoutingYAML, []string{"--draft-only"}, "--generation ai"},
		{"auto file needs whole-script mode", createRoutingYAML, []string{"--source-ddl", "missing.sql"}, "--generation ai"},
		{"AI apply", createRoutingYAML, []string{"--apply"}, "conflicts"},
		{"legacy suggestions", createRoutingYAML + "\nai_review: {suggest_fixes: true}\n", nil, "conflicts"},
		{"checked", createRoutingYAML, []string{"--fidelity", "checked"}, "conflicts"},
		{"draft deterministic", createRoutingYAML, []string{"--draft-only", "--generation", "deterministic"}, "require AI"},
		// Hybrid follows the AI routing rules, so it reaches the same lab
		// trust check; it has no draft and no source DDL file.
		{"hybrid flag", createRoutingYAML, []string{"--generation", "hybrid"}, "requires --lab-trust"},
		{"hybrid config", createRoutingYAML + "schema_generation: {mode: hybrid}\n", nil, "requires --lab-trust"},
		{"hybrid draft", createRoutingYAML, []string{"--generation", "hybrid", "--draft-only"}, "requires scratch rehearsal"},
		{"hybrid apply", createRoutingYAML, []string{"--generation", "hybrid", "--apply"}, "conflicts"},
		{"hybrid source DDL", createRoutingYAML, []string{"--generation", "hybrid", "--source-ddl", "source.sql"}, "unavailable in hybrid generation"},
		// An explicit override still wins over a hybrid pin. These rows reach
		// the next routing check, which proves selection did not stop at hybrid.
		{"hybrid config deterministic override", createRoutingYAML + "schema_generation: {mode: hybrid}\n", []string{"--draft-only", "--generation", "deterministic"}, "require AI"},
		{"hybrid config ai override", createRoutingYAML + "schema_generation: {mode: hybrid}\n", []string{"--generation", "ai"}, "requires --lab-trust"},
		{"UI draft", createRoutingYAML, []string{"--draft-only", "--deterministic-ui"}, "unavailable in the TUI"},
		{"configured production boundary", createRoutingYAML, nil, "requires --lab-trust"},
		{"protected endpoint", strings.Replace(createRoutingYAML, "host: scratch-source.invalid, database: lab", "host: SOURCE.invalid., database: development", 1), nil, "overlaps"},
		{"null block", "ai_migration: null", nil, "nonempty mapping"},
		{"literal scratch password", strings.Replace(createRoutingYAML, "${env:SMT_TEST_UNUSED_SOURCE}", "redact-this-value", 1), nil, "password reference"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := runAICommandTest(t, tt.raw, nil, tt.flags...)
			if err == nil || !strings.Contains(err.Error(), tt.want) || strings.Contains(err.Error(), "redact-this-value") {
				t.Fatalf("want %q, got %v", tt.want, err)
			}
		})
	}
}

// TestAICreateTemplatedHybridModeRefused covers a mode supplied through the
// legacy template loader. It is provisionally deterministic before expansion,
// so the expanded value must be resolved again: a templated hybrid pin
// cannot enrol AI roles, so it is refused unless an explicit override
// selects another mode. No pool is opened in either case
// that errors, because selection runs before runDeterministicCreate.
func TestAICreateTemplatedHybridModeRefused(t *testing.T) {
	const raw = `
source: {type: mssql, host: source.invalid, database: development}
target: {type: postgres, host: target.invalid, database: development}
schema_generation: {mode: "${env:SMT_TEST_GENERATION_MODE}"}
`
	t.Setenv("SMT_TEST_GENERATION_MODE", "hybrid")
	_, err := runAICommandTest(t, raw, nil)
	if err == nil || !strings.Contains(err.Error(), "requires ai_migration") {
		t.Fatalf("templated hybrid: want hybrid refusal, got %v", err)
	}
	// An explicit deterministic override still wins over the expanded pin;
	// --draft-only makes it stop at the next routing check, before any pool.
	_, err = runAICommandTest(t, raw, nil, "--draft-only", "--generation", "deterministic")
	if err == nil || !strings.Contains(err.Error(), "require AI") {
		t.Fatalf("templated hybrid with deterministic override: want draft refusal, got %v", err)
	}
}

func TestAICreateDraftRoutingAndPerRoleConsent(t *testing.T) {
	var aliases []config.MigrationRole
	var calls []migration.Role
	var setup bool
	backend := &aiCreateBackend{
		describe: func(_ context.Context, role config.MigrationRole) (migration.ProviderRoute, error) {
			aliases = append(aliases, role)
			if role.Provider == "named" {
				return migration.ProviderRoute{Model: "fixture", Endpoint: "http://127.0.0.1:1234"}, nil
			}
			return migration.ProviderRoute{Model: "fixture", Endpoint: "https://provider.invalid/v1"}, nil
		},
		setup: func(context.Context, *config.Config, config.MigrationRole, config.MigrationRole, migration.Preflight) (migration.Dependencies, error) {
			setup = true
			generate := testModel(func(_ context.Context, request migration.ModelRequest) (migration.ModelResponse, error) {
				calls = append(calls, request.Role)
				if request.Role == migration.TestAuthor {
					return migration.ModelResponse{Content: `{"cases":[{"id":"probe","steps":[{"op":"insert","table":"tab","values":{"id":1}}]}]}`}, nil
				}
				return migration.ModelResponse{Content: "synthetic script"}, nil
			})
			return migration.Dependencies{Source: testCatalog{}, Translator: generate, TestAuthor: generate,
				Scratch: draftValidator{t}, Artifacts: &migration.MemoryArtifacts{}}, nil
		},
	}
	if _, err := runAICommandTest(t, createRoutingYAML, backend, "--generation", "ai", "--draft-only"); err == nil || setup {
		t.Fatal("remote test author reached credentials without consent")
	}
	aliases = nil
	out := filepath.Join(t.TempDir(), "schema.sql")
	if err := os.WriteFile(out, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	report, err := runAICommandTest(t, createRoutingYAML, backend, "--generation", "ai", "--draft-only", "--allow-cloud", "--out", out)
	data, readErr := os.ReadFile(out)
	if err != nil || readErr != nil || string(data) != "keep" || !setup || !strings.Contains(report, "draft_only") ||
		len(aliases) != 2 || aliases[0].Provider != "named" || aliases[1].Provider != "tester" || aliases[1].Reasoning != "low" ||
		len(calls) != 2 || calls[0] != migration.TestAuthor || calls[1] != migration.Translator {
		t.Fatalf("draft did not route both roles or changed output: report %q, %v, %v", report, err, readErr)
	}
}

func TestAICreateRequiresIndependentScratchAttestation(t *testing.T) {
	called := false
	backend := &aiCreateBackend{
		describe: func(context.Context, config.MigrationRole) (migration.ProviderRoute, error) {
			return migration.ProviderRoute{Model: "fixture", Endpoint: "http://127.0.0.1"}, nil
		},
		attest: func(context.Context, *config.Config) (migration.LabIdentity, migration.LabIdentity, error) {
			return migration.LabIdentity{}, migration.LabIdentity{}, nil
		},
		setup: func(context.Context, *config.Config, config.MigrationRole, config.MigrationRole, migration.Preflight) (migration.Dependencies, error) {
			called = true
			return migration.Dependencies{}, errors.New("setup must not run")
		},
	}
	_, err := runAICommandTest(t, createRoutingYAML, backend)
	if called || err == nil || !strings.Contains(err.Error(), "unverified") {
		t.Fatalf("unattested scratch was admitted: %v", err)
	}
}

func TestNamedRoleDescriptorsAreCredentialIndependent(t *testing.T) {
	dir := &secrets.Config{AI: secrets.AIConfig{DefaultProvider: "named", Providers: map[string]*secrets.Provider{
		"named":  {Type: "lmstudio", Model: "local-fixture", BaseURL: "http://127.0.0.1:1234/v1"},
		"tester": {Type: "openai", Model: "remote-fixture"},
	}}}
	got, err := describeMigrationRole(dir, config.MigrationRole{Provider: "default", Reasoning: "off"})
	if err != nil || got.Model != "local-fixture" {
		t.Fatalf("explicit caller default did not resolve: %+v, %v", got, err)
	}
	got, err = describeMigrationRole(dir, config.MigrationRole{Provider: "tester", Reasoning: "low"})
	_, local, routeErr := migration.ProviderOrigin(got)
	if err != nil || routeErr != nil || local || got.Model != "remote-fixture" {
		t.Fatalf("remote role not resolved as metadata: %+v, %v", got, err)
	}
	// An Anthropic entry resolves to the Messages transport on the
	// provider's default origin; reasoning off has no Claude equivalent.
	dir.AI.Providers["claude"] = &secrets.Provider{Type: "anthropic", Model: "claude-fixture"}
	got, err = describeMigrationRole(dir, config.MigrationRole{Provider: "claude", Reasoning: "medium"})
	endpoint, local, routeErr := migration.ModelEndpoint(got.Kind, got)
	if err != nil || routeErr != nil || local || got.Kind != migration.AnthropicMessages || endpoint != "https://api.anthropic.com/v1/messages" {
		t.Fatalf("Anthropic role not resolved: %+v, %q, %v, %v", got, endpoint, err, routeErr)
	}
	if _, err := describeMigrationRole(dir, config.MigrationRole{Provider: "claude", Reasoning: "off"}); err == nil {
		t.Fatal("Anthropic route accepted reasoning off")
	}
	dir.AI.Providers["Tester"] = dir.AI.Providers["tester"]
	if _, err := describeMigrationRole(dir, config.MigrationRole{Provider: "tester"}); err == nil {
		t.Fatal("ambiguous provider case alias accepted")
	}
	if _, err := describeMigrationRole(dir, config.MigrationRole{Provider: "absent"}); err == nil {
		t.Fatal("unknown provider alias accepted")
	}
}

func TestOfflineReportWithUnusableMigrationConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bundle.json")
	payload := fmt.Sprintf(`{"Version":%d,"Report":{"RunID":"saved","Outcome":"draft_only"}}`, migration.BundleVersion)
	if err := os.WriteFile(path, []byte(payload), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	app := cli.App{Flags: globalFlags(), Commands: []*cli.Command{aiCommand(nil)}, Writer: &out,
		ExitErrHandler: func(*cli.Context, error) {}}
	err := app.RunContext(t.Context(), []string{"smt", "-c", "/nonexistent/migration.yaml", "ai", "report", "--bundle", path})
	if err != nil || !strings.Contains(out.String(), "draft_only") {
		t.Fatalf("offline report tried to load configuration: %s, %v", out.String(), err)
	}
}

// TestDeterministicVerifyRouting covers `smt create --generation
// deterministic --verify`: the renderer writes the candidate, so only the
// test author is described, given credentials and consent, and the run goes
// through migration.Verify with the deterministic author and no translator.
// The program's own rendering and scratch execution are covered in the
// migration package; here the injected catalog is refused before scratch.
func TestDeterministicVerifyRouting(t *testing.T) {
	refusals := []struct {
		name  string
		raw   string
		flags []string
		want  string
	}{
		{"auto resolves to hybrid", createRoutingYAML, []string{"--verify"}, "requires deterministic generation"},
		{"explicit ai", createRoutingYAML, []string{"--verify", "--generation", "ai"}, "requires deterministic generation"},
		{"no migration roles", "source: {type: mssql}\ntarget: {type: postgres}\n", []string{"--verify", "--generation", "deterministic"}, "requires ai_migration"},
		{"apply", createRoutingYAML, []string{"--verify", "--generation", "deterministic", "--apply"}, "cannot be combined"},
		{"draft", createRoutingYAML, []string{"--verify", "--generation", "deterministic", "--draft-only"}, "cannot be combined"},
		{"tui", createRoutingYAML, []string{"--verify", "--deterministic-ui"}, "unavailable in the TUI"},
		{"opt-in fidelity", createRoutingYAML, []string{"--verify", "--generation", "deterministic", "--fidelity", "checked"}, "conflicts"},
		{"no lab trust", createRoutingYAML, []string{"--verify", "--generation", "deterministic"}, "requires --lab-trust"},
	}
	for _, tt := range refusals {
		t.Run(tt.name, func(t *testing.T) {
			_, err := runAICommandTest(t, tt.raw, nil, tt.flags...)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("want %q, got %v", tt.want, err)
			}
		})
	}

	lab := func(engine, server string) migration.LabIdentity {
		return migration.LabIdentity{Engine: engine, Server: server, Database: "lab", Namespace: "lab", Principal: "writer-" + server,
			Lease: "lease-" + server, Version: "1", AdministratorDesignated: true, ProtectedResourcesExcluded: true,
			PrivilegesVerified: true, NamespaceVerified: true, CleanupReady: true}
	}
	var described []config.MigrationRole
	var setupTranslator *config.MigrationRole
	var calls []migration.Role
	backend := &aiCreateBackend{
		describe: func(_ context.Context, role config.MigrationRole) (migration.ProviderRoute, error) {
			described = append(described, role)
			return migration.ProviderRoute{Model: "fixture", Endpoint: "https://provider.invalid/v1"}, nil
		},
		attest: func(context.Context, *config.Config) (migration.LabIdentity, migration.LabIdentity, error) {
			return lab("mssql", "source-lab"), lab("postgres", "target-lab"), nil
		},
		setup: func(_ context.Context, _ *config.Config, translator, _ config.MigrationRole, p migration.Preflight) (migration.Dependencies, error) {
			setupTranslator = &translator
			if p.Translator != (migration.ProviderRoute{}) {
				t.Fatalf("a translator route reached setup: %+v", p.Translator)
			}
			generate := testModel(func(_ context.Context, request migration.ModelRequest) (migration.ModelResponse, error) {
				calls = append(calls, request.Role)
				return migration.ModelResponse{}, errors.New("no model call is expected before the catalog check")
			})
			return migration.Dependencies{Source: testCatalog{}, TestAuthor: generate,
				Scratch: draftValidator{t}, Artifacts: &migration.MemoryArtifacts{}}, nil
		},
	}
	flags := []string{"--verify", "--generation", "deterministic"}
	if _, err := runAICommandTest(t, createRoutingYAML, backend, flags...); err == nil || setupTranslator != nil {
		t.Fatalf("a remote test author reached credentials without --allow-cloud: %v", err)
	}
	described = nil
	report, err := runAICommandTest(t, createRoutingYAML, backend, append(flags, "--allow-cloud")...)
	// The injected catalog is not a current fact catalog, so the program
	// renderer refuses it at preflight, before any model or scratch call.
	if err == nil || !strings.Contains(err.Error(), "deterministic_program_refused") {
		t.Fatalf("an unrenderable catalog was not refused: %v\n%s", err, report)
	}
	if len(described) != 1 || described[0].Provider != "tester" {
		t.Fatalf("described roles = %+v, want only the test author", described)
	}
	if setupTranslator == nil || *setupTranslator != (config.MigrationRole{}) || len(calls) != 0 {
		t.Fatalf("translator role %+v reached setup or models were called: %v", setupTranslator, calls)
	}
	for _, want := range []string{"Generation mode deterministic selected", "translator unused", "test_author uses fixture", `Candidate written by "deterministic"; no translator calls.`} {
		if !strings.Contains(report, want) {
			t.Errorf("report lacks %q:\n%s", want, report)
		}
	}
	if strings.Contains(report, "Generation mode ai selected") {
		t.Errorf("report claims AI generation:\n%s", report)
	}
}

// TestHybridCreateRouting proves --generation hybrid reaches PlanHybrid:
// both roles are described and set up, and the run stops at the hybrid
// preflight that only PlanHybrid has, because the injected scratch does
// not render programs. No model is called.
func TestHybridCreateRouting(t *testing.T) {
	lab := func(engine, server string) migration.LabIdentity {
		return migration.LabIdentity{Engine: engine, Server: server, Database: "lab", Namespace: "lab", Principal: "writer-" + server,
			Lease: "lease-" + server, Version: "1", AdministratorDesignated: true, ProtectedResourcesExcluded: true,
			PrivilegesVerified: true, NamespaceVerified: true, CleanupReady: true}
	}
	var described []config.MigrationRole
	var calls []migration.Role
	backend := &aiCreateBackend{
		describe: func(_ context.Context, role config.MigrationRole) (migration.ProviderRoute, error) {
			described = append(described, role)
			return migration.ProviderRoute{Model: "fixture", Endpoint: "https://provider.invalid/v1"}, nil
		},
		attest: func(context.Context, *config.Config) (migration.LabIdentity, migration.LabIdentity, error) {
			return lab("mssql", "source-lab"), lab("postgres", "target-lab"), nil
		},
		setup: func(_ context.Context, _ *config.Config, _, _ config.MigrationRole, p migration.Preflight) (migration.Dependencies, error) {
			if p.Translator == (migration.ProviderRoute{}) || p.TestAuthor == (migration.ProviderRoute{}) {
				t.Fatalf("hybrid setup lacks a role route: %+v", p)
			}
			generate := testModel(func(_ context.Context, request migration.ModelRequest) (migration.ModelResponse, error) {
				calls = append(calls, request.Role)
				return migration.ModelResponse{}, errors.New("no model call is expected before preflight")
			})
			return migration.Dependencies{Source: testCatalog{}, TestAuthor: generate, Translator: generate,
				Scratch: draftValidator{t}, Artifacts: &migration.MemoryArtifacts{}}, nil
		},
	}
	// The remote roles need consent before any setup.
	if _, err := runAICommandTest(t, createRoutingYAML, backend, "--generation", "hybrid"); err == nil || !strings.Contains(err.Error(), "requires --allow-cloud") {
		t.Fatalf("remote hybrid roles ran without consent: %v", err)
	}
	// The flag and a configuration pin both reach PlanHybrid.
	for _, run := range []struct {
		name  string
		raw   string
		flags []string
	}{
		{"flag", createRoutingYAML, []string{"--generation", "hybrid", "--allow-cloud"}},
		{"configured default", createRoutingYAML, []string{"--allow-cloud"}},
		{"auto override", createRoutingYAML + "schema_generation: {mode: ai}\n", []string{"--generation", "auto", "--allow-cloud"}},
		{"config pin", createRoutingYAML + "schema_generation: {mode: hybrid}\n", []string{"--allow-cloud"}},
	} {
		described, calls = nil, nil
		report, err := runAICommandTest(t, run.raw, backend, run.flags...)
		if err == nil || !strings.Contains(err.Error(), "hybrid_program_requires_native_scratch") {
			t.Fatalf("%s: hybrid did not reach PlanHybrid: %v\n%s", run.name, err, report)
		}
		if len(described) != 2 || len(calls) != 0 {
			t.Fatalf("%s: described %d roles, %d model calls", run.name, len(described), len(calls))
		}
		for _, want := range []string{"Generation mode hybrid selected", "the translator writes only the fragments", "translator uses fixture", "test_author uses fixture",
			"Gaps 0 found, 0 verified, 0 unverified. Translator calls 0."} {
			if !strings.Contains(report, want) {
				t.Errorf("%s: report lacks %q:\n%s", run.name, want, report)
			}
		}
	}
}

// TestHybridGapReport pins the gap lines phase 5 records per run: each
// gap's status and reason, then the totals and translator calls. A run
// without gaps prints none of them unless it is hybrid, which records its
// totals.
func TestHybridGapReport(t *testing.T) {
	report := migration.Report{DDLCalls: 3, Gaps: []migration.GapReport{
		{ID: "default:t:c", Kind: "default", Table: "t", Status: migration.GapVerified},
		{ID: "check:t:ck", Kind: "check", Table: "t", Status: "unverified", Reason: "gap_not_exercised"},
	}}
	var b bytes.Buffer
	writeHybridGaps(&b, report, true)
	want := `Gap "default:t:c" "default" on "t": "verified" "".
Gap "check:t:ck" "check" on "t": "unverified" "gap_not_exercised".
Gaps 2 found, 1 verified, 1 unverified. Translator calls 3.
`
	if b.String() != want {
		t.Fatalf("gap report:\n%s", b.String())
	}
	// A hybrid run with no gaps still records its totals; any other run
	// without gaps prints nothing.
	b.Reset()
	writeHybridGaps(&b, migration.Report{}, true)
	if b.String() != "Gaps 0 found, 0 verified, 0 unverified. Translator calls 0.\n" {
		t.Fatalf("hybrid run without gaps printed %q", b.String())
	}
	b.Reset()
	writeHybridGaps(&b, migration.Report{DDLCalls: 1}, false)
	if b.Len() != 0 {
		t.Fatalf("plain AI report printed %q", b.String())
	}
}

func TestHybridReportShowsInsertLimits(t *testing.T) {
	var b bytes.Buffer
	r := migration.Report{Required: []migration.Operation{migration.Insert}, Untested: []migration.Operation{migration.Update, migration.Delete}, Limitations: []string{"Bounded UTC instants.", "No explicit identity writes."}}
	writeAIReport(&b, r, true)
	for _, word := range []string{"update", "delete", "Shared insert scope", r.Limitations[0], r.Limitations[1]} {
		if !strings.Contains(b.String(), word) {
			t.Fatalf("missing %q in %q", word, b.String())
		}
	}
	b.Reset()
	r.Required = []migration.Operation{migration.Insert, migration.Update, migration.Delete}
	r.Untested = nil
	writeAIReport(&b, r, true)
	if !strings.Contains(b.String(), "Shared write scope") || strings.Contains(b.String(), "Shared insert scope") {
		t.Fatal(b.String())
	}
	b.Reset()
	r.Limitations = nil
	writeAIReport(&b, r, true)
	if strings.Contains(b.String(), "Shared ") {
		t.Fatal("unexpected scope on a native run")
	}
}

// Simulate a renderer diagnostic during evidence reporting. Sharing the
// original logger with stdout catches even a single extraneous log line.
type diagnosticReportWriter struct{ bytes.Buffer }

func (w *diagnosticReportWriter) Write(p []byte) (int, error) {
	logging.Warn("synthetic renderer diagnostic")
	return w.Buffer.Write(p)
}

func TestAIReportJSONSeparatesDiagnostics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bundle.json")
	payload := fmt.Sprintf(`{"Version":%d,"Report":{"RunID":"saved","Outcome":"draft_only"}}`, migration.BundleVersion)
	if err := os.WriteFile(path, []byte(payload), 0600); err != nil {
		t.Fatal(err)
	}
	var out diagnosticReportWriter
	var diagnostics bytes.Buffer
	previous := logging.SwapOutput(&out.Buffer)
	defer logging.SetOutput(previous)
	level := logging.GetLevel()
	logging.SetLevel(logging.LevelWarn)
	defer logging.SetLevel(level)
	app := cli.App{Flags: globalFlags(), Commands: []*cli.Command{aiCommand(nil)}, Writer: &out, ErrWriter: &diagnostics, ExitErrHandler: func(*cli.Context, error) {}}
	if err := app.RunContext(t.Context(), []string{"smt", "ai", "report", "--bundle", path, "--json"}); err != nil {
		t.Fatal(err)
	}
	if !json.Valid(out.Bytes()) || !strings.Contains(diagnostics.String(), "synthetic renderer diagnostic") {
		t.Fatalf("stdout=%q stderr=%q", out.String(), diagnostics.String())
	}
	logging.Warn("after report")
	if !strings.Contains(out.String(), "after report") {
		t.Fatal("report failed to restore logging destination")
	}
}
