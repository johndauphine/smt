package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/johndauphine/smt/experimental/migration"
	"github.com/johndauphine/smt/internal/config"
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

func TestAICreateRefusesBeforeCredentialsOrPools(t *testing.T) {
	for _, tt := range []struct {
		name  string
		raw   string
		flags []string
		want  string
	}{
		{"draft apply without AI", "", []string{"--draft-only", "--apply"}, "cannot be combined"},
		{"auto no scratch", strings.Split(createRoutingYAML, "  scratch:")[0], nil, "both scratch"},
		{"AI apply", createRoutingYAML, []string{"--apply"}, "conflicts"},
		{"legacy suggestions", createRoutingYAML + "\nai_review: {suggest_fixes: true}\n", nil, "conflicts"},
		{"checked", createRoutingYAML, []string{"--fidelity", "checked"}, "conflicts"},
		{"draft deterministic", createRoutingYAML, []string{"--draft-only", "--generation", "deterministic"}, "require AI"},
		{"hybrid flag", createRoutingYAML, []string{"--generation", "hybrid"}, "hybrid generation is planned but not available yet"},
		{"hybrid config", createRoutingYAML + "schema_generation: {mode: hybrid}\n", nil, "hybrid generation is planned but not available yet"},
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
// so the expanded value must be resolved again: hybrid is refused unless an
// explicit override selects another mode. No pool is opened in either case
// that errors, because selection runs before runDeterministicCreate.
func TestAICreateTemplatedHybridModeRefused(t *testing.T) {
	const raw = `
source: {type: mssql, host: source.invalid, database: development}
target: {type: postgres, host: target.invalid, database: development}
schema_generation: {mode: "${env:SMT_TEST_GENERATION_MODE}"}
`
	t.Setenv("SMT_TEST_GENERATION_MODE", "hybrid")
	_, err := runAICommandTest(t, raw, nil)
	if err == nil || !strings.Contains(err.Error(), "hybrid generation is planned but not available yet") {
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
	if _, err := runAICommandTest(t, createRoutingYAML, backend, "--draft-only"); err == nil || setup {
		t.Fatal("remote test author reached credentials without consent")
	}
	aliases = nil
	out := filepath.Join(t.TempDir(), "schema.sql")
	if err := os.WriteFile(out, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	report, err := runAICommandTest(t, createRoutingYAML, backend, "--draft-only", "--allow-cloud", "--out", out)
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
