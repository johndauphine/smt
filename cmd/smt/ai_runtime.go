package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/johndauphine/smt/experimental/migration"
	"github.com/johndauphine/smt/internal/checkpoint"
	"github.com/johndauphine/smt/internal/config"
	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/secrets"
	"github.com/urfave/cli/v2"
)

type configuredScratch interface {
	migration.ScratchFactory
	Attest(context.Context) (migration.ScratchPair, error)
	ProtectionDigest() string
}

type aiRuntimeIO struct {
	profiles  func(string) ([]byte, error)
	providers func() (*secrets.Config, error)
	source    func(migration.NativeMetadataOptions) (migration.CatalogReader, error)
	scratch   func(migration.NativeScratchOptions) (configuredScratch, error)
}

func realAIRuntime() aiRuntimeIO {
	return aiRuntimeIO{profiles: readProfile, providers: secrets.Load, source: migration.NewNativeMetadataSource, scratch: func(opts migration.NativeScratchOptions) (configuredScratch, error) {
		return migration.NewNativeScratch(opts)
	}}
}

type operatorLabs struct {
	Version                              int
	Metadata                             migration.MetadataTrust
	Labs                                 migration.LabInventory
	SourceAlias, TargetAlias             string
	JournalDirectory                     string
	SourceCredentials, TargetCredentials migration.LabPasswords // references only
}

func labTrustFlag() cli.Flag {
	return &cli.StringFlag{Name: "lab-trust", Usage: "Private administrator trust manifest, independent of migration YAML"}
}

func evidenceKeyFlag() cli.Flag {
	return &cli.StringFlag{Name: "evidence-key", Usage: "Optional private Ed25519 PKCS#8 PEM key for signing evidence receipts"}
}

func dataDirFlag() cli.Flag {
	return &cli.StringFlag{Name: "data-dir", Usage: "Private local evidence and history directory"}
}

func readPrivateOperatorFile(filename string, limit int64) ([]byte, error) {
	if filename == "" {
		return nil, fmt.Errorf("an explicit private file path is required")
	}
	st, err := os.Lstat(filename)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > limit {
		return nil, fmt.Errorf("operator file must be private, regular, and within the size limit")
	}
	f, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("could not open the private operator file")
	}
	defer f.Close()
	full, err := f.Stat()
	if err != nil || !os.SameFile(st, full) {
		return nil, fmt.Errorf("operator file changed during read")
	}
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, fmt.Errorf("operator file could not be read safely")
	}
	return raw, nil
}

func readOperatorLabs(filename string) (operatorLabs, error) {
	var labs operatorLabs
	if filename == "" {
		return labs, fmt.Errorf("AI migration requires --lab-trust")
	}
	raw, err := readPrivateOperatorFile(filename, 1<<20)
	if err != nil {
		return labs, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&labs) != nil || dec.Decode(new(any)) != io.EOF || labs.Version != 1 {
		return operatorLabs{}, fmt.Errorf("invalid or incompatible administrator trust manifest")
	}
	return labs, nil
}

var aiEnvRef = regexp.MustCompile(`^\$\{env:([A-Za-z_][A-Za-z0-9_]*)\}$`)
var aiFileRef = regexp.MustCompile(`^\$\{file:([^}\r\n]+)\}$`)

func privateReference(raw string) bool {
	if aiEnvRef.MatchString(raw) {
		return true
	}
	file := aiFileRef.FindStringSubmatch(raw)
	return len(file) == 2 && filepath.IsAbs(file[1])
}

func resolveAIReference(raw string) (string, error) {
	if !privateReference(raw) {
		return "", fmt.Errorf("AI migration credentials require env or absolute private-file references")
	}
	var content string
	if env := aiEnvRef.FindStringSubmatch(raw); len(env) == 2 {
		content = os.Getenv(env[1])
	} else {
		file := aiFileRef.FindStringSubmatch(raw)
		data, err := readPrivateOperatorFile(file[1], 64<<10)
		if err != nil {
			return "", fmt.Errorf("configured private credential file is unavailable")
		}
		content = strings.TrimSuffix(strings.TrimSuffix(string(data), "\n"), "\r")
	}
	if strings.TrimSpace(content) == "" || len(content) > 64<<10 || strings.ContainsRune(content, 0) {
		return "", fmt.Errorf("configured credential reference is empty or invalid")
	}
	return content, nil
}

func (t operatorLabs) checkScratch() error {
	if err := t.Labs.Check(); err != nil {
		return err
	}
	if !filepath.IsAbs(t.JournalDirectory) || t.SourceAlias == "" || t.TargetAlias == "" || t.SourceAlias == t.TargetAlias {
		return fmt.Errorf("administrator trust requires distinct aliases and an absolute shared lease journal")
	}
	var refs []string
	refs = append(refs, t.SourceCredentials.Builder, t.SourceCredentials.Writer, t.TargetCredentials.Builder, t.TargetCredentials.Writer)
	for _, r := range refs {
		if !privateReference(r) {
			return fmt.Errorf("scratch roles require explicit private credential references")
		}
	}
	if t.SourceCredentials.Builder == t.SourceCredentials.Writer || t.TargetCredentials.Builder == t.TargetCredentials.Writer {
		return fmt.Errorf("construction and writer roles require separate credentials")
	}
	return nil
}

func sameTrustedRoute(host string, port int, route migration.VerifiedRoute) bool {
	addr, err := netip.ParseAddrPort(route.Address)
	if err != nil || port != 0 && port != int(addr.Port()) {
		return false
	}
	configured := strings.TrimSuffix(strings.ToLower(host), ".")
	ip, err := netip.ParseAddr(configured)
	if err == nil {
		return ip.Unmap() == addr.Addr().Unmap()
	}
	return configured != "" && configured == strings.TrimSuffix(strings.ToLower(route.ServerName), ".")
}

func (t operatorLabs) checkCreate(cfg *config.Config, draft bool) error {
	source := t.Metadata
	if err := source.Check(); err != nil {
		return err
	}
	if cfg.Source.Type != source.Resource.Engine || cfg.Source.Database != source.Resource.Database ||
		cfg.Source.User != source.User || (cfg.Source.Schema != "" && cfg.Source.Schema != source.Namespace) ||
		!sameTrustedRoute(cfg.Source.Host, cfg.Source.Port, source.Route) || !privateReference(cfg.Source.Password) {
		return fmt.Errorf("source configuration must match independent metadata trust and use a credential reference")
	}
	if cfg.Target.Host != "" || cfg.Target.Database != "" || cfg.Target.User != "" || cfg.Target.Password != "" {
		return fmt.Errorf("AI migration target configuration permits only a dialect and schema descriptor")
	}
	if draft {
		return nil
	}
	if err := t.checkScratch(); err != nil {
		return err
	}
	if !t.Labs.Protects(source.Resource, source.Route.Address) {
		return fmt.Errorf("administrator inventory omits the selected source server or address")
	}
	if t.SourceAlias != cfg.AIMigration.Scratch.Source || t.TargetAlias != cfg.AIMigration.Scratch.Target ||
		t.Labs.Source.Resource.Engine != cfg.Source.Type || t.Labs.Target.Resource.Engine != cfg.Target.Type {
		return fmt.Errorf("configured scratch aliases and engine pair must match independent trust")
	}
	for i, lab := range []migration.LabTrust{t.Labs.Source, t.Labs.Target} {
		ref := []string{t.SourceAlias, t.TargetAlias}[i]
		if conn, ok := cfg.AIMigration.Connections[ref]; ok &&
			(driver.Canonicalize(conn.Type) != lab.Resource.Engine || conn.Database != lab.Resource.Database ||
				(conn.Schema != "" && conn.Schema != lab.Namespace) || conn.User != "" || conn.Password != "" ||
				!sameTrustedRoute(conn.Host, conn.Port, lab.Route)) {
			return fmt.Errorf("scratch connection descriptors cannot override independent trust or credentials")
		}
	}
	return nil
}

func labsRuntime(t operatorLabs, edge aiRuntimeIO) (configuredScratch, error) {
	if err := t.checkScratch(); err != nil {
		return nil, err
	}
	journal, err := migration.NewFileLeaseJournal(t.JournalDirectory)
	if err != nil {
		return nil, err
	}
	resolve := func(refs migration.LabPasswords) (migration.LabPasswords, error) {
		a, err := resolveAIReference(refs.Builder)
		if err != nil {
			return migration.LabPasswords{}, err
		}
		b, err := resolveAIReference(refs.Writer)
		if err != nil {
			return migration.LabPasswords{}, err
		}
		return migration.LabPasswords{Builder: a, Writer: b}, nil
	}
	a, err := resolve(t.SourceCredentials)
	if err != nil {
		return nil, err
	}
	b, err := resolve(t.TargetCredentials)
	if err != nil {
		return nil, err
	}
	return edge.scratch(migration.NativeScratchOptions{Inventory: t.Labs, Source: a, Target: b, Journal: journal})
}

func configuredCreate(c *cli.Context, cfg *config.Config, s migration.Selection, edge aiRuntimeIO, profile string) (*aiCreateBackend, error) {
	labs, err := readOperatorLabs(c.String("lab-trust"))
	if err != nil {
		return nil, err
	}
	if err := labs.checkCreate(cfg, s.Draft); err != nil {
		return nil, err
	}
	if s.Draft && !migration.SupportedTargetVersion(cfg.Target.Type, cfg.AIMigration.TargetVersion) {
		return nil, fmt.Errorf("draft requires ai_migration.target_version within the supported static subset")
	}
	dataDir, err := aiDataDir(c, cfg.Migration.DataDir)
	if err != nil {
		return nil, err
	}
	if !s.Draft {
		if err := checkAIOutput(c, dataDir, labs.JournalDirectory); err != nil {
			return nil, err
		}
	}

	signer, err := readEvidenceSigner(c.String("evidence-key"))
	if err != nil {
		return nil, err
	}
	files, err := migration.NewFileArtifacts(dataDir, signer)
	if err != nil {
		return nil, err
	}
	var directory *secrets.Config
	var scratch configuredScratch
	var closers []func()
	backend := &aiCreateBackend{close: func() {
		for _, closeFn := range closers {
			closeFn()
		}
	}}
	backend.describe = func(_ context.Context, role config.MigrationRole) (migration.ProviderRoute, error) {
		if directory == nil {
			directory, err = edge.providers()
			if err != nil {
				return migration.ProviderRoute{}, err
			}
		}
		return describeMigrationRole(directory, role)
	}
	backend.attest = func(ctx context.Context, _ *config.Config) (migration.LabIdentity, migration.LabIdentity, error) {
		scratch, err = labsRuntime(labs, edge)
		if err != nil {
			return migration.LabIdentity{}, migration.LabIdentity{}, err
		}
		pair, err := scratch.Attest(ctx)
		return pair.Source, pair.Target, err
	}
	backend.setup = func(_ context.Context, _ *config.Config, translator, tester config.MigrationRole, p migration.Preflight) (migration.Dependencies, error) {
		password, err := resolveAIReference(cfg.Source.Password)
		if err != nil {
			return migration.Dependencies{}, err
		}
		source, err := edge.source(migration.NativeMetadataOptions{Trust: labs.Metadata, Password: password,
			Include: cfg.Migration.IncludeTables, Exclude: cfg.Migration.ExcludeTables})
		if err != nil {
			return migration.Dependencies{}, err
		}
		model := func(role config.MigrationRole, route migration.ProviderRoute) (migration.Model, error) {
			provider, _, err := namedMigrationProvider(directory, role.Provider)
			if err != nil {
				return nil, err
			}
			key := provider.APIKey
			if strings.HasPrefix(key, "${") {
				key, err = resolveAIReference(key)
				if err != nil {
					return nil, err
				}
			}
			client, err := migration.NewHTTPModel(migration.HTTPModelOptions{Kind: route.Kind, Route: route, Key: key,
				Reasoning: role.Reasoning, Consent: p.Disclosure, Timeout: time.Duration(provider.TimeoutSeconds) * time.Second})
			if err != nil {
				return nil, err
			}
			closers = append(closers, client.CloseIdleConnections)
			return client, nil
		}
		a, err := model(translator, p.Translator)
		if err != nil {
			return migration.Dependencies{}, err
		}
		b, err := model(tester, p.TestAuthor)
		if err != nil {
			return migration.Dependencies{}, err
		}
		artifacts := aiHistoryStore{files: files, dataDir: dataDir, stateFile: c.String("state-file"), profile: profile, kind: "ai_plan"}
		var rehearsal migration.ScratchFactory = migration.DraftValidator{}
		if !s.Draft {
			rehearsal = scratch
		}
		return migration.Dependencies{Translator: a, TestAuthor: b, Source: source, Scratch: rehearsal, Artifacts: artifacts}, nil
	}
	return backend, nil
}

func checkAIOutput(c *cli.Context, dataDir, journalDir string) error {
	if c.String("out") == "" {
		return nil
	}
	path, err := filepath.Abs(c.String("out"))
	if err != nil {
		return err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("verified output parent is unavailable")
	}
	path = filepath.Join(parent, filepath.Base(path))
	configPath, _ := configPathOf(c)
	for _, protected := range []string{configPath, c.String("lab-trust"), c.String("evidence-key"), c.String("state-file")} {
		if protected == "" {
			continue
		}
		actual, err := filepath.Abs(protected)
		if err != nil {
			return err
		}
		if resolved, err := filepath.EvalSymlinks(actual); err == nil {
			actual = resolved
		}
		if actual == path {
			return fmt.Errorf("verified output may not replace configuration, trust, keys or state")
		}
	}
	for _, scope := range []string{filepath.Join(dataDir, "runs"), journalDir} {
		if scope == "" {
			continue
		}
		actual, err := filepath.Abs(scope)
		if err != nil {
			return err
		}
		if resolved, err := filepath.EvalSymlinks(actual); err == nil {
			actual = resolved
		}
		if path == actual || strings.HasPrefix(path, actual+string(os.PathSeparator)) {
			return fmt.Errorf("verified output must be separate from evidence and leases")
		}
	}
	return nil
}

func aiDataDir(c *cli.Context, configured string) (string, error) {
	path := c.String("data-dir")
	if path == "" {
		path = configured
	}
	if path == "" || strings.HasPrefix(path, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		if path == "" {
			path = filepath.Join(home, ".smt")
		} else {
			path = filepath.Join(home, strings.TrimPrefix(path, "~/"))
		}
	}
	return filepath.Abs(path)
}

func readEvidenceSigner(path string) (ed25519.PrivateKey, error) {
	if path == "" {
		return nil, nil
	}
	data, err := readPrivateOperatorFile(path, 16<<10)
	if err != nil {
		return nil, err
	}
	block, rest := pem.Decode(data)
	if block == nil || len(bytes.TrimSpace(rest)) != 0 || block.Type != "PRIVATE KEY" {
		return nil, fmt.Errorf("evidence signing key must be a private Ed25519 PKCS#8 PEM key")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	ed, ok := key.(ed25519.PrivateKey)
	if err != nil || !ok {
		return nil, fmt.Errorf("unsupported evidence signing key")
	}
	return ed, nil
}

type aiHistoryStore struct {
	files                             migration.ArtifactStore
	dataDir, stateFile, profile, kind string
}

func (s aiHistoryStore) Save(ctx context.Context, id, raw string) error {
	if err := s.files.Save(ctx, id, raw); err != nil {
		return err
	}
	var safe struct{ Report migration.Report }
	if err := json.Unmarshal([]byte(raw), &safe); err != nil {
		return err
	}
	var state checkpoint.StateBackend
	var err error
	if s.stateFile != "" {
		state, err = checkpoint.NewFileState(s.stateFile)
	} else {
		state, err = checkpoint.New(s.dataDir)
	}
	if err != nil {
		return err
	}
	defer state.Close()
	r := safe.Report
	if err := state.CreateRun(id, s.kind, "", "", struct {
		Source, Target string
		Scope          []migration.Operation
	}{r.SourceEngine, r.TargetEngine, r.Required}, s.profile, ""); err != nil {
		return err
	}
	if err := state.UpdatePhase(id, "ai_evidence"); err != nil {
		return err
	}
	status := "failed"
	detail := string(r.Outcome)
	if r.Outcome == migration.VerifiedForSuite || r.Outcome == migration.DraftOnly {
		status, detail = "success", ""
	}
	return state.CompleteRun(id, status, detail)
}

func routeLabel(route migration.ProviderRoute) string {
	if endpoint, _, err := migration.ModelEndpoint(route.Kind, route); err == nil {
		return endpoint
	}
	origin, _, _ := migration.ProviderOrigin(route)
	return origin
}
