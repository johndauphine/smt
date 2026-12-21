package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/johndauphine/smt/experimental/migration"
	"github.com/johndauphine/smt/internal/checkpoint"
	"github.com/johndauphine/smt/internal/config"
	"github.com/johndauphine/smt/internal/exitcodes"
	"github.com/johndauphine/smt/internal/secrets"
	"github.com/urfave/cli/v2"
)

// The scripted translator in this fixture returns whole SQL scripts.
const runtimeAIConfig = `
source: {type: mssql, host: 127.0.0.1, port: 1439, database: sourcefixture, schema: sourcefixture, user: reader, password: "${env:SMT_STAGE5_TEST_META}"}
target: {type: postgres}
schema_generation: {mode: ai}
ai_migration:
  translator: {provider: scripted-translator}
  test_author: {provider: scripted-author}
  target_version: "16.5"
  scratch: {source: east, target: west}
`

const weakScript = `CREATE TABLE "tab" ("id" bigint NULL);`
const goodScript = `CREATE TABLE "tab" ("id" bigint NOT NULL);`
const scriptedSuite = `{"cases":[{"id":"first","steps":[{"op":"insert","table":"tab","values":[{"column":"id","value":{"bind":"int64","value":"11"}}]}]}]}`

type runtimeScratch struct {
	digest                  string
	id                      string
	opened, closed, targets *atomic.Int32
	deny                    bool
}

func (s runtimeScratch) ProtectionDigest() string { return s.digest }
func (s runtimeScratch) Attest(context.Context) (migration.ScratchPair, error) {
	if s.deny {
		return migration.ScratchPair{}, errors.New("scripted denied physical attestation")
	}
	lab := func(engine, version, label string) migration.LabIdentity {
		return migration.LabIdentity{Engine: engine, Version: version, Server: label, Database: label, Namespace: label,
			Principal: label, Lease: s.id + label, AdministratorDesignated: true, ProtectedResourcesExcluded: true,
			PrivilegesVerified: true, NamespaceVerified: true, CleanupReady: true}
	}
	return migration.ScratchPair{Source: lab("mssql", "16.0", "east"), Target: lab("postgres", "16.5", "west")}, nil
}
func (s runtimeScratch) Validate(ctx context.Context, r migration.ValidationRequest) (bool, error) {
	return (migration.DraftValidator{}).Validate(ctx, r)
}
func (s runtimeScratch) Open(_ context.Context, r migration.ScratchRequest) (migration.ScratchSession, migration.Build, error) {
	s.opened.Add(1)
	fidelity, value := migration.FidelityPass, "11"
	if r.Side == migration.TargetSide {
		s.targets.Add(1)
		switch r.Script {
		case weakScript:
			fidelity, value = migration.FidelityDifference, "12"
		case goodScript:
		default:
			return nil, migration.Build{}, errors.New("unapproved script reached target")
		}
	} else if r.Script != "" {
		return nil, migration.Build{}, errors.New("source received candidate SQL")
	}
	return runtimeSession{value, s.closed}, migration.Build{Fidelity: fidelity, CatalogKey: r.Engine + r.Script}, nil
}

type runtimeSession struct {
	value  string
	closed *atomic.Int32
}

func (s runtimeSession) Close(context.Context) error { s.closed.Add(1); return nil }
func (s runtimeSession) Observe(_ context.Context, c migration.FrozenCase) ([]migration.StepObservation, error) {
	if c.Case.ID != "first" || c.Actions.Digest == "" {
		return nil, errors.New("scratch did not receive frozen typed programs")
	}
	count := int64(1)
	return []migration.StepObservation{{Step: 1, Kind: migration.Accepted, Affected: &count, Tables: []migration.TableSnapshot{
		{Table: "tab", Rows: []map[string]migration.Value{{"id": {Kind: migration.Number, Text: s.value}}}},
	}}}, nil
}

type runtimeFixture struct {
	t                                                                   *testing.T
	base, path, trust, key, public                                      string
	io                                                                  aiRuntimeIO
	directory                                                           *secrets.Config
	modelCalls, authCalls, labCalls, openCalls, closeCalls, targetCalls atomic.Int32
	deny                                                                bool
	unsafe                                                              bool
}

func privateFixtureFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func newRuntimeFixture(t *testing.T) *runtimeFixture {
	t.Helper()
	f := &runtimeFixture{t: t, base: t.TempDir()}
	if err := os.Chmod(f.base, 0700); err != nil {
		t.Fatal(err)
	}
	f.path = filepath.Join(f.base, "migration.yaml")
	f.trust = filepath.Join(f.base, "admin-trust.json")
	f.key = filepath.Join(f.base, "signer.pem")
	f.public = filepath.Join(f.base, "verify.pem")
	privateFixtureFile(t, f.path, []byte(runtimeAIConfig))
	rootServer := httptest.NewTLSServer(http.NotFoundHandler())
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootServer.Certificate().Raw})
	rootServer.Close()
	slot := func(engine, version, address, n string) migration.LabTrust {
		return migration.LabTrust{Resource: migration.ResourceIdentity{Engine: engine, Server: n, DatabaseID: n, Database: n},
			Route:     migration.VerifiedRoute{Address: address, ServerName: "fixture", SPKISHA256: strings.Repeat("ab", 32), RootPEM: ca},
			Namespace: n, NamespaceID: n, Version: version, MarkerSHA256: strings.Repeat(n[:1], 64),
			BuilderPrincipal: "builder" + n, WriterPrincipal: "writer" + n, BuilderUser: "builder" + n, WriterUser: "writer" + n}
	}
	source := migration.MetadataTrust{Resource: migration.ResourceIdentity{Engine: "mssql", Server: "protectedhost", DatabaseID: "3", Database: "sourcefixture"},
		Route:     migration.VerifiedRoute{Address: "127.0.0.1:1439", ServerName: "fixture", SPKISHA256: strings.Repeat("ef", 32), RootPEM: ca},
		Namespace: "sourcefixture", NamespaceID: "1", Principal: "reader", User: "reader", Version: "16.0"}
	trust := operatorLabs{Version: 1, Metadata: source, Labs: migration.LabInventory{Version: 1,
		Source: slot("mssql", "16.0", "127.0.0.1:1440", "east"), Target: slot("postgres", "16.5", "127.0.0.1:5440", "west"),
		Protected: []migration.ResourceIdentity{source.Resource}, ProtectedAddresses: []string{source.Route.Address}},
		SourceAlias: "east", TargetAlias: "west", JournalDirectory: filepath.Join(f.base, "journal"),
		SourceCredentials: migration.LabPasswords{Builder: "${env:SMT_STAGE5_TEST_EAST_BUILDER}", Writer: "${env:SMT_STAGE5_TEST_EAST_WRITER}"},
		TargetCredentials: migration.LabPasswords{Builder: "${env:SMT_STAGE5_TEST_WEST_BUILDER}", Writer: "${env:SMT_STAGE5_TEST_WEST_WRITER}"}}
	trust.Labs.Target.MarkerSHA256 = strings.Repeat("ab", 32)
	raw, err := json.Marshal(trust)
	if err != nil {
		t.Fatal(err)
	}
	privateFixtureFile(t, f.trust, raw)
	public, secret, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(secret)
	if err != nil {
		t.Fatal(err)
	}
	privateFixtureFile(t, f.key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	der, err = x509.MarshalPKIXPublicKey(public)
	if err != nil {
		t.Fatal(err)
	}
	privateFixtureFile(t, f.public, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
	for _, suffix := range []string{"META", "EAST_BUILDER", "EAST_WRITER", "WEST_BUILDER", "WEST_WRITER"} {
		t.Setenv("SMT_STAGE5_TEST_"+suffix, "synthetic-"+suffix)
	}
	server := httptest.NewServer(http.HandlerFunc(f.handleModels))
	t.Cleanup(server.Close)
	f.directory = &secrets.Config{AI: secrets.AIConfig{Providers: map[string]*secrets.Provider{
		"scripted-translator": {Type: "openai", Model: "fixture-translator", BaseURL: server.URL, APIKey: "dummy"},
		"scripted-author":     {Type: "lmstudio", Model: "fixture-author", BaseURL: server.URL},
	}}}
	f.io = aiRuntimeIO{
		providers: func() (*secrets.Config, error) {
			f.authCalls.Add(1)
			if f.directory == nil {
				return nil, errors.New("providers removed")
			}
			return f.directory, nil
		},
		source: func(o migration.NativeMetadataOptions) (migration.CatalogReader, error) {
			if o.Password != "synthetic-META" || o.Trust.Resource != source.Resource {
				t.Fatal("source metadata trust or credential not scoped")
			}
			return testCatalog{}, nil
		},
		scratch: func(o migration.NativeScratchOptions) (configuredScratch, error) {
			n := f.labCalls.Add(1)
			if o.Journal == nil || !o.Inventory.Protects(source.Resource, source.Route.Address) ||
				o.Source.Builder != "synthetic-EAST_BUILDER" || o.Target.Writer != "synthetic-WEST_WRITER" {
				t.Fatal("scratch edge received incomplete independent protection or role credentials")
			}
			return runtimeScratch{o.Inventory.ProtectionDigest(), fmt.Sprint(n), &f.openCalls, &f.closeCalls, &f.targetCalls, f.deny}, nil
		},
	}
	return f
}

func (f *runtimeFixture) handleModels(w http.ResponseWriter, r *http.Request) {
	f.modelCalls.Add(1)
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		f.t.Error(err)
		return
	}
	enc := json.NewEncoder(w)
	switch r.URL.Path {
	case "/v1/chat/completions":
		raw, _ := json.Marshal(body)
		if strings.Contains(string(raw), weakScript) || strings.Contains(string(raw), "target_names") ||
			strings.Contains(string(raw), "synthetic-META") {
			f.t.Error("test author received candidate, target bindings, or credential")
		}
		_ = enc.Encode(map[string]any{"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": scriptedSuite}}}})
	case "/v1/responses":
		if body["store"] != false {
			f.t.Error("Responses request was stored")
		}
		var input map[string]any
		if err := json.Unmarshal([]byte(body["input"].(string)), &input); err != nil {
			f.t.Error(err)
			return
		}
		output := weakScript
		if correction := input["correction"]; correction != nil {
			evidence, ok := correction.(map[string]any)
			if f.unsafe {
				if !ok || evidence["Stage"] != "policy" || evidence["Issue"] != "script_refused" {
					f.t.Errorf("unsafe-script feedback was not limited to the policy finding: %v", correction)
				}
			} else if !ok || evidence["CaseID"] != "first" || evidence["Verdict"] != "effect_mismatch" {
				f.t.Errorf("correction did not carry bounded independent evidence: %v", correction)
			}
			output = goodScript
		}
		if f.unsafe {
			output = "DROP TABLE tab;"
		}
		_ = enc.Encode(map[string]any{"status": "completed", "output": []any{map[string]any{"role": "assistant", "status": "completed", "type": "message",
			"content": []any{map[string]any{"type": "output_text", "text": output}}}}})
	default:
		f.t.Errorf("unexpected mock endpoint %s", r.URL.Path)
	}
}

func (f *runtimeFixture) call(global, args []string) (string, error) {
	var out bytes.Buffer
	create := createCommand()
	create.Action = func(c *cli.Context) error { return runCreateRuntime(c, nil, f.io) }
	app := cli.App{Flags: globalFlags(), Commands: []*cli.Command{create, aiCommandRuntime(nil, f.io)}, Writer: &out, ErrWriter: &out,
		ExitErrHandler: func(*cli.Context, error) {}}
	command := append([]string{"smt", "-c", f.path}, global...)
	err := app.RunContext(f.t.Context(), append(command, args...))
	return out.String(), err
}

func (f *runtimeFixture) createArgs(extra ...string) []string {
	return append([]string{"create", "--lab-trust", f.trust, "--data-dir", f.base, "--evidence-key", f.key, "--out", filepath.Join(f.base, "review.sql")}, extra...)
}

func (f *runtimeFixture) oneRun() string {
	f.t.Helper()
	dirs, err := os.ReadDir(filepath.Join(f.base, "runs"))
	if err != nil || len(dirs) != 1 {
		f.t.Fatalf("expected one evidence run: %v %v", dirs, err)
	}
	return dirs[0].Name()
}

func TestConfiguredAICommandCorrectionReportSignedReplayAndTamper(t *testing.T) {
	f := newRuntimeFixture(t)
	out, err := f.call(nil, f.createArgs())
	if err != nil || !strings.Contains(out, "verified_for_suite") || f.modelCalls.Load() != 3 ||
		f.labCalls.Load() != 1 || f.openCalls.Load() != f.closeCalls.Load() {
		t.Fatalf("configured AI failed: %s %v", out, err)
	}
	sql, err := os.ReadFile(filepath.Join(f.base, "review.sql"))
	if err != nil || string(sql) != goodScript {
		t.Fatalf("verified output differs: %q %v", sql, err)
	}
	id := f.oneRun()
	state, err := checkpoint.New(f.base)
	if err != nil {
		t.Fatal(err)
	}
	row, err := state.GetRunByID(id)
	_ = state.Close()
	if err != nil || row.Kind != "ai_plan" || row.Status != "success" {
		t.Fatalf("SQLite history not populated: %+v, %v", row, err)
	}
	f.directory = nil
	out, err = f.call(nil, []string{"ai", "report", "--data-dir", f.base, "--run", id, "--verify-key", f.public})
	if err != nil || !strings.Contains(out, "verified_for_suite") || f.authCalls.Load() != 1 {
		t.Fatalf("offline report failed: %s %v", out, err)
	}
	stateFile := filepath.Join(f.base, "replay-state.yaml")
	out, err = f.call([]string{"--state-file", stateFile}, []string{"ai", "replay", "--run", id, "--data-dir", f.base,
		"--verify-key", f.public, "--lab-trust", f.trust})
	if err != nil || !strings.Contains(out, "verified_for_suite") || f.modelCalls.Load() != 3 || f.authCalls.Load() != 1 {
		t.Fatalf("replay used providers or failed: %s %v", out, err)
	}
	fs, err := checkpoint.NewFileState(stateFile)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := fs.GetAllRuns()
	_ = fs.Close()
	if err != nil || len(runs) != 1 || runs[0].Kind != "ai_replay" || runs[0].Status != "success" {
		t.Fatalf("YAML replay history missing: %+v, %v", runs, err)
	}
	before := f.labCalls.Load()
	privateFixtureFile(t, filepath.Join(f.base, "runs", id, "ai", "bundle.json"), []byte(`{"edited":true}`))
	_, err = f.call(nil, []string{"ai", "replay", "--run", id, "--data-dir", f.base, "--verify-key", f.public, "--lab-trust", f.trust})
	if err == nil || f.labCalls.Load() != before {
		t.Fatal("tampered evidence reached scratch")
	}
}

func TestConfiguredAIDraftAndRefusalsDoNotTouchExistingOutput(t *testing.T) {
	for _, scenario := range []string{"draft", "deny-lab", "deny-cloud", "unsafe"} {
		t.Run(scenario, func(t *testing.T) {
			f := newRuntimeFixture(t)
			outPath := filepath.Join(f.base, "review.sql")
			privateFixtureFile(t, outPath, []byte("preserve"))
			var extra []string
			switch scenario {
			case "draft":
				extra = []string{"--draft-only"}
			case "deny-lab":
				f.deny = true
			case "deny-cloud":
				f.directory.AI.Providers["scripted-author"].BaseURL = "https://remote.invalid/v1"
			case "unsafe":
				f.unsafe = true
			}
			report, err := f.call(nil, f.createArgs(extra...))
			after, _ := os.ReadFile(outPath)
			if string(after) != "preserve" || f.targetCalls.Load() != 0 {
				t.Fatalf("unverified mode touched output or target: %s %v", report, err)
			}
			switch scenario {
			case "draft":
				if err != nil || f.modelCalls.Load() != 2 || f.labCalls.Load() != 0 {
					t.Fatalf("draft ran scratch: %s %v", report, err)
				}
				id := f.oneRun()
				if _, err := os.Stat(filepath.Join(f.base, "runs", id, "ai", "draft.sql")); err != nil {
					t.Fatal(err)
				}
			case "deny-lab", "deny-cloud":
				if err == nil || f.modelCalls.Load() != 0 || f.openCalls.Load() != 0 {
					t.Fatalf("denial contacted model or scratch: %s %v", report, err)
				}
			case "unsafe":
				if err == nil || f.modelCalls.Load() < 2 {
					t.Fatalf("unsafe model response was not evaluated: %s %v", report, err)
				}
			}
		})
	}
}

func TestConfiguredAIProfileRoundTripKeepsCredentialReferences(t *testing.T) {
	f := newRuntimeFixture(t)
	// Exercise a profile saved without a mode before the default changed.
	privateFixtureFile(t, f.path, []byte(strings.Replace(runtimeAIConfig, "schema_generation: {mode: ai}\n", "", 1)))
	cfg, payload, err := config.ReadProfileInput(f.path)
	if err != nil || cfg.SchemaGeneration.Mode != "" || !strings.Contains(string(payload), "${env:SMT_STAGE5_TEST_META}") ||
		strings.Contains(string(payload), "synthetic-META") {
		t.Fatalf("AI profile lost omission or substituted credential: %v", err)
	}
	t.Setenv("SMT_MASTER_KEY", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32)))
	history, err := checkpoint.New(filepath.Join(f.base, "profiledb"))
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	if err := history.SaveProfile("ai-fixture", "synthetic", payload); err != nil {
		t.Fatal(err)
	}
	f.io.profiles = history.GetProfile
	if _, err := f.call([]string{"--profile", "ai-fixture"}, f.createArgs("--draft-only")); err == nil ||
		!strings.Contains(err.Error(), "--generation ai") || f.modelCalls.Load() != 0 || f.labCalls.Load() != 0 {
		t.Fatalf("automatic profile draft bypassed hybrid selection: %v", err)
	}
	report, err := f.call([]string{"--profile", "ai-fixture"}, f.createArgs("--generation", "ai", "--draft-only"))
	if err != nil || !strings.Contains(report, "draft_only") || f.labCalls.Load() != 0 {
		t.Fatalf("profile draft failed: %s %v", report, err)
	}
}

func TestConfiguredAIRefusesAnOmittedProtectedSourceBeforeProviderResolution(t *testing.T) {
	f := newRuntimeFixture(t)
	raw, err := os.ReadFile(f.trust)
	if err != nil {
		t.Fatal(err)
	}
	var manifest operatorLabs
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	manifest.Labs.Protected[0].DatabaseID = "another-db"
	manifest.Labs.Protected[0].Server = "another-server"
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	privateFixtureFile(t, f.trust, encoded)
	_, err = f.call(nil, f.createArgs())
	if err == nil || !strings.Contains(err.Error(), "omits the selected source") || f.authCalls.Load() != 0 ||
		f.labCalls.Load() != 0 || f.modelCalls.Load() != 0 {
		t.Fatalf("incomplete protection reached credentials, lab or provider: %v", err)
	}
}

func TestConfiguredAICreateWithTrustEnvAndOfflineReport(t *testing.T) {
	f := newRuntimeFixture(t)
	t.Setenv("SMT_AI_LAB_TRUST", f.trust)
	configured := runtimeAIConfig + "\nmigration:\n  data_dir: " + f.base + "\n"
	privateFixtureFile(t, f.path, []byte(configured))
	out, err := f.call(nil, []string{"create"})
	if err != nil || !strings.Contains(out, "verified_for_suite") || f.labCalls.Load() != 1 {
		t.Fatalf("ordinary create failed: %v / %s", err, out)
	}
	id := f.oneRun()
	evidence := filepath.Join(f.base, "runs", id, "ai")
	script, err := os.ReadFile(filepath.Join(evidence, "selected.sql"))
	if err != nil || string(script) != goodScript {
		t.Fatalf("exact reviewed script was not published: %v", err)
	}
	f.io.providers = func() (*secrets.Config, error) { t.Fatal("report resolved provider credentials"); return nil, nil }
	f.io.source = func(migration.NativeMetadataOptions) (migration.CatalogReader, error) {
		t.Fatal("report opened source")
		return nil, nil
	}
	f.io.scratch = func(migration.NativeScratchOptions) (configuredScratch, error) {
		t.Fatal("report opened scratch")
		return nil, nil
	}
	t.Setenv("SMT_AI_LAB_TRUST", filepath.Join(f.base, "missing-trust.json"))
	privateFixtureFile(t, f.path, []byte("broken: ["))
	args := []string{"ai", "report", "--bundle", evidence, "--json"}
	out, err = f.call(nil, args)
	second, secondErr := f.call(nil, args)
	var report struct {
		Digest        string
		Authenticated bool
		Report        migration.Report
	}
	if err != nil || secondErr != nil || out != second || json.Unmarshal([]byte(out), &report) != nil ||
		report.Authenticated || report.Report.RunID != id || report.Report.Outcome != migration.VerifiedForSuite ||
		report.Report.Counts.Scored != 1 || len(report.Digest) != 64 {
		t.Fatalf("offline output is incomplete or unstable: %s / %v / %v", out, err, secondErr)
	}
	_, err = f.call(nil, []string{"ai", "report", "--run", "missing-run", "--data-dir", f.base})
	if exitCodeForError(err) != exitcodes.IOError {
		t.Fatalf("missing evidence got exit %d: %v", exitCodeForError(err), err)
	}
	_, err = f.call(nil, append(args, "--digest", strings.Repeat("0", 64)))
	if exitCodeForError(err) != exitcodes.ValidationError {
		t.Fatalf("mismatched digest got exit %d: %v", exitCodeForError(err), err)
	}
}

func TestMetadataOnlyDraftAvoidsScratchAndHistory(t *testing.T) {
	f := newRuntimeFixture(t)
	t.Setenv("SMT_AI_LAB_TRUST", filepath.Join(f.base, "missing-trust.json"))
	labs, err := readOperatorLabs(f.trust)
	if err != nil {
		t.Fatal(err)
	}
	metaOnly, err := json.Marshal(struct {
		Version  int
		Metadata migration.MetadataTrust
	}{Version: 1, Metadata: labs.Metadata})
	if err != nil {
		t.Fatal(err)
	}
	privateFixtureFile(t, f.trust, metaOnly)
	privateFixtureFile(t, f.path, []byte(strings.ReplaceAll(runtimeAIConfig, "  scratch: {source: east, target: west}\n", "")))
	for _, varName := range []string{"EAST_BUILDER", "EAST_WRITER", "WEST_BUILDER", "WEST_WRITER"} {
		t.Setenv("SMT_STAGE5_TEST_"+varName, "")
	}
	state := filepath.Join(f.base, "no-history.yaml")
	report, err := f.call([]string{"--state-file", state}, []string{"create", "--draft-only", "--lab-trust", f.trust, "--data-dir", f.base})
	if err != nil || !strings.Contains(report, "draft_only") || !strings.Contains(report, "no rehearsal") ||
		f.labCalls.Load() != 0 || f.modelCalls.Load() != 2 {
		t.Fatalf("metadata-only draft did not complete: %s / %v", report, err)
	}
	for _, path := range []string{state, filepath.Join(f.base, "migrate.db"), labs.JournalDirectory} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("draft created state or scratch path %s", path)
		}
	}
}

func TestAIExportAndStateProtectIndependentTrustMaterial(t *testing.T) {
	for _, name := range []string{"migrate.db", "source-password", "admin-trust.json", "state-in-evidence"} {
		t.Run(name, func(t *testing.T) {
			f := newRuntimeFixture(t)
			path := filepath.Join(f.base, name)
			var globals, options []string
			options = []string{"create", "--lab-trust", f.trust, "--data-dir", f.base}
			switch name {
			case "source-password":
				privateFixtureFile(t, f.path, []byte(strings.Replace(runtimeAIConfig, "${env:SMT_STAGE5_TEST_META}", "${file:"+path+"}", 1)))
				privateFixtureFile(t, path, []byte("synthetic-META"))
				options = append(options, "--out", path)
			case "admin-trust.json":
				globals = []string{"--state-file", f.trust}
			case "state-in-evidence":
				globals = []string{"--state-file", filepath.Join(f.base, "runs", "state.yaml")}
			default:
				options = append(options, "--out", path)
			}
			_, err := f.call(globals, options)
			if exitCodeForError(err) != exitcodes.ConfigError || f.authCalls.Load() != 0 || f.labCalls.Load() != 0 || f.modelCalls.Load() != 0 {
				t.Fatalf("unsafe state or export reached dependencies: %v", err)
			}
		})
	}
}

func TestAIProtectsAliasesOfFilesAndEvidenceDirectories(t *testing.T) {
	for _, test := range []string{"output hard link", "state hard link", "SQLite sidecar hard link", "case alias of trust", "case alias of evidence directory", "case alias before evidence exists"} {
		t.Run(test, func(t *testing.T) {
			f := newRuntimeFixture(t)
			args := []string{"create", "--lab-trust", f.trust, "--data-dir", f.base}
			var global []string
			alias := filepath.Join(f.base, "alias")
			switch test {
			case "output hard link":
				if err := os.Link(f.trust, alias); err != nil {
					t.Fatal(err)
				}
				args = append(args, "--out", alias)
			case "state hard link":
				if err := os.Link(f.trust, alias); err != nil {
					t.Fatal(err)
				}
				global = []string{"--state-file", alias}
			case "SQLite sidecar hard link":
				if err := os.Link(f.trust, filepath.Join(f.base, "migrate.db-shm")); err != nil {
					t.Fatal(err)
				}
			case "case alias of trust":
				alias = filepath.Join(f.base, "ADMIN-TRUST.JSON")
				requireSameFileOnFixtureFS(t, f.trust, alias)
				args = append(args, "--out", alias)
			case "case alias of evidence directory":
				dir := filepath.Join(f.base, "runs")
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
				alias = filepath.Join(f.base, "RUNS")
				requireSameFileOnFixtureFS(t, dir, alias)
				global = []string{"--state-file", filepath.Join(alias, "state.yaml")}
			case "case alias before evidence exists":
				global = []string{"--state-file", filepath.Join(f.base, "RUNS", "state.yaml")}
			}
			_, err := f.call(global, args)
			if exitCodeForError(err) != exitcodes.ConfigError || f.authCalls.Load() != 0 || f.labCalls.Load() != 0 || f.modelCalls.Load() != 0 {
				t.Fatalf("aliased output or history path reached dependencies: %v", err)
			}
		})
	}
}

func TestAIVerifiedOutputReservesFirstRunHistoryNames(t *testing.T) {
	for _, test := range []struct {
		out, state string
	}{
		{out: "MIGRATE.DB"},
		{out: "MIGRATE.DB-WAL"},
		{out: "MIGRATE.DB-SHM"},
		{out: "MIGRATE.DB-JOURNAL"},
		{out: "HISTORY.YAML", state: "history.yaml"},
	} {
		t.Run(test.out, func(t *testing.T) {
			f := newRuntimeFixture(t)
			out := filepath.Join(f.base, test.out)
			state := ""
			var global []string
			if test.state != "" {
				state = filepath.Join(f.base, test.state)
				global = []string{"--state-file", state}
			}
			_, err := f.call(global, []string{"create", "--lab-trust", f.trust, "--data-dir", f.base, "--out", out})
			if exitCodeForError(err) != exitcodes.ConfigError || f.authCalls.Load() != 0 || f.labCalls.Load() != 0 || f.modelCalls.Load() != 0 {
				t.Fatalf("first-run history collision reached dependencies: %v", err)
			}
			for _, path := range []string{out, filepath.Join(f.base, "migrate.db"), state} {
				if path != "" {
					if _, err := os.Lstat(path); !os.IsNotExist(err) {
						t.Fatalf("first-run collision created %s: %v", filepath.Base(path), err)
					}
				}
			}
		})
	}
}

func TestAIVerifiedOutputChecksDestinationAtPublication(t *testing.T) {
	for _, scenario := range []string{"created", "replaced", "edited", "removed", "unchanged"} {
		t.Run(scenario, func(t *testing.T) {
			f := newRuntimeFixture(t)
			out := filepath.Join(f.base, "review.sql")
			const original = "original review"
			const late = "review saved during rehearsal"
			if scenario != "created" {
				privateFixtureFile(t, out, []byte(original))
			}
			source := f.io.source
			f.io.source = func(opts migration.NativeMetadataOptions) (migration.CatalogReader, error) {
				switch scenario {
				case "created", "edited":
					privateFixtureFile(t, out, []byte(late))
				case "replaced":
					next := filepath.Join(f.base, "replacement.sql")
					privateFixtureFile(t, next, []byte(late))
					if err := os.Rename(next, out); err != nil {
						t.Fatal(err)
					}
				case "removed":
					if err := os.Remove(out); err != nil {
						t.Fatal(err)
					}
				}
				return source(opts)
			}

			report, err := f.call(nil, f.createArgs())
			want := late
			if scenario == "unchanged" {
				want = goodScript
				if err != nil {
					t.Fatalf("verified export did not replace the unchanged regular destination: %v", err)
				}
			} else if exitCodeForError(err) != exitcodes.IOError {
				t.Errorf("export did not refuse the changed destination: %v", err)
			}
			if !strings.Contains(report, "verified_for_suite") {
				t.Fatalf("rehearsal did not produce verified evidence: %s", report)
			}
			saved, err := migration.LoadEvidence(filepath.Join(f.base, "runs", f.oneRun(), "ai"), migration.EvidenceTrust{})
			if err != nil || saved.Bundle.Report.Outcome != migration.VerifiedForSuite {
				t.Fatalf("verified evidence did not survive publication: %v", err)
			}
			raw, err := os.ReadFile(out)
			if scenario == "removed" {
				if !os.IsNotExist(err) {
					t.Fatalf("export recreated the removed file: %v", err)
				}
			} else if err != nil || string(raw) != want {
				t.Fatalf("unexpected destination contents: %q, %v", raw, err)
			}
		})
	}
}

func requireSameFileOnFixtureFS(t *testing.T, original, alias string) {
	t.Helper()
	a, err := os.Stat(original)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.Stat(alias)
	if os.IsNotExist(err) {
		t.Skip("fixture filesystem distinguishes case")
	}
	if err != nil || !os.SameFile(a, b) {
		t.Fatalf("fixture alias does not identify the expected file: %v", err)
	}
}

func TestStandaloneBundleReplayProtectsOriginalEvidence(t *testing.T) {
	f := newRuntimeFixture(t)
	if _, err := f.call(nil, f.createArgs()); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(f.base, "runs", f.oneRun(), "ai")
	original := filepath.Join(dir, "report.json")
	before, err := os.ReadFile(original)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := migration.LoadEvidence(dir, migration.EvidenceTrust{})
	if err != nil {
		t.Fatal(err)
	}
	replayDir := filepath.Join(t.TempDir(), "replay")
	labCalls := f.labCalls.Load()
	_, err = f.call([]string{"--state-file", original}, []string{"ai", "replay", "--bundle", filepath.Join(dir, "bundle.json"),
		"--digest", loaded.Digest, "--data-dir", replayDir, "--lab-trust", f.trust})
	if exitCodeForError(err) != exitcodes.ConfigError || f.labCalls.Load() != labCalls {
		t.Fatalf("replay attempted to use original evidence as history state: %v", err)
	}
	after, err := os.ReadFile(original)
	if err != nil || !bytes.Equal(after, before) {
		t.Fatalf("replay changed the original report: %v", err)
	}
}

func TestAIIncompleteDeclaredScopeKeepsOutputAndReplays(t *testing.T) {
	f := newRuntimeFixture(t)
	privateFixtureFile(t, f.path, []byte(runtimeAIConfig+"  required_operations: [insert, update]\n"))
	path := filepath.Join(f.base, "review.sql")
	privateFixtureFile(t, path, []byte("existing"))
	report, err := f.call(nil, f.createArgs())
	if exitCodeForError(err) != exitcodes.ValidationError || !strings.Contains(report, "update tab") ||
		!strings.Contains(report, "incomplete") {
		t.Fatalf("incomplete scope got unexpected report or exit: %s / %v", report, err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "existing" {
		t.Fatal("incomplete scope replaced the requested output")
	}
	n := f.modelCalls.Load()
	f.directory = nil
	id := f.oneRun()
	report, err = f.call(nil, []string{"ai", "replay", "--run", id, "--data-dir", f.base, "--verify-key", f.public, "--lab-trust", f.trust})
	if exitCodeForError(err) != exitcodes.ValidationError || !strings.Contains(report, "incomplete") ||
		!strings.Contains(report, "Evidence SHA-256") || f.modelCalls.Load() != n {
		t.Fatalf("incomplete replay failed to reproduce the saved evidence without models: %s / %v", report, err)
	}
}

func TestHistoryFailureRetainsEvidenceAndSuppressesExport(t *testing.T) {
	f := newRuntimeFixture(t)
	path := filepath.Join(f.base, "review.sql")
	privateFixtureFile(t, path, []byte("existing"))
	out, err := f.call([]string{"--state-file", f.base}, f.createArgs())
	if exitCodeForError(err) != exitcodes.StateError || !strings.Contains(out, "Evidence SHA-256") {
		t.Fatalf("checkpoint failure lost saved evidence: %s / %v", out, err)
	}
	bundle := filepath.Join(f.base, "runs", f.oneRun(), "ai")
	_, err = migration.LoadEvidence(bundle, migration.EvidenceTrust{})
	if err != nil {
		t.Fatalf("written evidence could not be inspected: %v", err)
	}
	original, _ := os.ReadFile(path)
	if string(original) != "existing" {
		t.Fatal("checkpoint failure replaced output")
	}
}

func TestOperatorTrustTemplateAndMigrationExample(t *testing.T) {
	f := newRuntimeFixture(t)
	fixture, err := readOperatorLabs(f.trust)
	if err != nil {
		t.Fatal(err)
	}
	template, err := os.ReadFile(filepath.Join("..", "..", "docs", "examples", "ai-lab-trust.json"))
	if err != nil {
		t.Fatal(err)
	}
	privateFixtureFile(t, f.trust, template)
	example, err := readOperatorLabs(f.trust)
	if err != nil {
		t.Fatalf("documented manifest is not valid versioned JSON: %v", err)
	}
	yaml, err := os.ReadFile(filepath.Join("..", "..", "docs", "examples", "ai-migration.yaml.example"))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.RawAIConfig(yaml)
	if err != nil {
		t.Fatal(err)
	}
	if example.Metadata.Check() == nil || example.Labs.Check() == nil {
		t.Fatal("placeholder template accidentally provided usable trust")
	}
	// Substitute safe test values while keeping the documented topology,
	// credentials, and metadata/alias matching.
	route := func(r *migration.VerifiedRoute, fixture migration.VerifiedRoute) {
		r.SPKISHA256, r.RootPEM = fixture.SPKISHA256, fixture.RootPEM
	}
	route(&example.Metadata.Route, fixture.Metadata.Route)
	example.Metadata.Resource.Server, example.Metadata.Resource.DatabaseID = "metadata.example", "8"
	example.Metadata.NamespaceID, example.Metadata.Version = "1", "16.0"
	example.Labs.Protected[0] = example.Metadata.Resource
	example.Labs.Protected[1].DatabaseID = "9999"
	example.Labs.Protected[1].Server = "deployment.example"
	fill := func(lab *migration.LabTrust, record migration.LabTrust, server, db string) {
		route(&lab.Route, record.Route)
		lab.Resource.Server, lab.Resource.DatabaseID = server, db
		lab.NamespaceID, lab.MarkerSHA256, lab.Version = "10", record.MarkerSHA256, record.Version
	}
	fill(&example.Labs.Source, fixture.Labs.Source, "source-lab.example", "27")
	fill(&example.Labs.Target, fixture.Labs.Target, "target-lab.example", "28")
	example.JournalDirectory = filepath.Join(f.base, "placeholders")
	if err := checkScratchOptions(cfg); err != nil {
		t.Fatal(err)
	}
	if err := example.checkCreate(cfg, false); err != nil {
		t.Fatalf("materialized manifest and YAML examples disagree: %v", err)
	}
	edited := strings.Replace(string(template), `"Version": 1`, `"Version": 1, "version": 1`, 1)
	privateFixtureFile(t, f.trust, []byte(edited))
	if _, err := readOperatorLabs(f.trust); err == nil {
		t.Fatal("trust parser accepted an ambiguous administrator field")
	}
}

func TestExperimentalAICommandHelpMatchesScope(t *testing.T) {
	f := newRuntimeFixture(t)
	for _, scenario := range []struct {
		args    []string
		must    []string
		mustNot string
	}{
		{[]string{"create", "--help"}, []string{"SMT_AI_LAB_TRUST", "--draft-only", "--allow-cloud", "--generation"}, "--deterministic-ui"},
		{[]string{"ai", "report", "--help"}, []string{"--bundle", "--json", "--digest"}, "--lab-trust"},
		{[]string{"ai", "replay", "--help"}, []string{"--lab-trust", "SMT_AI_LAB_TRUST", "--verify-key"}, "--allow-cloud"},
	} {
		output, err := f.call(nil, scenario.args)
		if err != nil || strings.Contains(output, scenario.mustNot) {
			t.Fatalf("unexpected help for %q: %s / %v", scenario.args, output, err)
		}
		for _, phrase := range scenario.must {
			if !strings.Contains(output, phrase) {
				t.Fatalf("help for %q omits %s", scenario.args, phrase)
			}
		}
	}
}
