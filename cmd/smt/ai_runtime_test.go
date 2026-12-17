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
	"github.com/johndauphine/smt/internal/secrets"
	"github.com/urfave/cli/v2"
)

const runtimeAIConfig = `
source: {type: mssql, host: 127.0.0.1, port: 1439, database: sourcefixture, schema: sourcefixture, user: reader, password: "${env:SMT_STAGE5_TEST_META}"}
target: {type: postgres}
ai_migration:
  translator: {provider: scripted-translator}
  test_author: {provider: scripted-author}
  target_version: "16.5"
  scratch: {source: east, target: west}
`

const weakScript = `CREATE TABLE "tab" ("id" bigint NULL);`
const goodScript = `CREATE TABLE "tab" ("id" bigint NOT NULL);`
const scriptedSuite = `{"cases":[{"id":"first","steps":[{"op":"insert","table":"tab","values":{"id":{"bind":"int64","value":"11"}}}]}]}`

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
	report, err := f.call([]string{"--profile", "ai-fixture"}, f.createArgs("--draft-only"))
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
