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
	"reflect"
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
	return &cli.StringFlag{Name: "lab-trust", EnvVars: []string{"SMT_AI_LAB_TRUST"},
		Usage: "Private administrator trust manifest supplied independently of migration YAML"}
}

func evidenceKeyFlag() cli.Flag {
	return &cli.StringFlag{Name: "evidence-key", Usage: "Optional private Ed25519 PKCS#8 PEM key for signing evidence receipts"}
}

func dataDirFlag() cli.Flag {
	return &cli.StringFlag{Name: "data-dir", Usage: "Private local evidence and history directory"}
}

func readPrivateOperatorFile(filename string, limit int64) ([]byte, error) {
	return readOperatorFile(filename, limit, true)
}

func readOperatorFile(filename string, limit int64, private bool) ([]byte, error) {
	if filename == "" {
		return nil, fmt.Errorf("an explicit private file path is required")
	}
	st, err := os.Lstat(filename)
	if err != nil || !st.Mode().IsRegular() || private && st.Mode().Perm()&0077 != 0 || st.Size() > limit {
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
		return labs, fmt.Errorf("AI migration requires --lab-trust or SMT_AI_LAB_TRUST")
	}
	raw, err := readPrivateOperatorFile(filename, 1<<20)
	if err != nil {
		return labs, err
	}
	keys := json.NewDecoder(bytes.NewReader(raw))
	keys.UseNumber()
	if !uniqueTrustKeys(keys, 0) {
		return labs, fmt.Errorf("invalid or ambiguous administrator trust manifest")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&labs) != nil || dec.Decode(new(any)) != io.EOF || labs.Version != 1 {
		return operatorLabs{}, fmt.Errorf("invalid or incompatible administrator trust manifest")
	}
	return labs, nil
}

// Go decodes JSON field names case-insensitively. Reject duplicate spellings
// before decoding so an identity cannot be silently replaced by a later value.
func uniqueTrustKeys(dec *json.Decoder, depth int) bool {
	if depth > 12 {
		return false
	}
	token, err := dec.Token()
	if err != nil {
		return false
	}
	switch token {
	case json.Delim('{'):
		seen := make(map[string]bool)
		for dec.More() {
			key, err := dec.Token()
			name, ok := key.(string)
			name = strings.ToLower(name)
			if err != nil || !ok || seen[name] || !uniqueTrustKeys(dec, depth+1) {
				return false
			}
			seen[name] = true
		}
	case json.Delim('['):
		for dec.More() {
			if !uniqueTrustKeys(dec, depth+1) {
				return false
			}
		}
	default:
		return true
	}
	_, err = dec.Token()
	return err == nil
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
	if cfg.Source.TrustServerCert || (cfg.Source.Encrypt != nil && !*cfg.Source.Encrypt) ||
		cfg.Source.SSLMode == "disable" || (cfg.Source.Auth != "" && cfg.Source.Auth != "password") ||
		cfg.Source.Krb5Conf != "" || cfg.Source.Keytab != "" || cfg.Source.Realm != "" || cfg.Source.SPN != "" {
		return fmt.Errorf("AI source metadata requires independently pinned TLS and password authentication")
	}
	if !draft && !t.Labs.Protects(source.Resource, source.Route.Address) {
		return fmt.Errorf("administrator inventory omits the selected source server or address")
	}
	return t.checkDestination(cfg, draft)
}

func (t operatorLabs) checkDestination(cfg *config.Config, draft bool) error {
	descriptor := config.TargetConfig{Type: cfg.Target.Type, Schema: cfg.Target.Schema}
	if cfg.Target != descriptor {
		return fmt.Errorf("AI migration target configuration permits only a dialect and schema descriptor")
	}
	if draft {
		return nil
	}
	if err := t.checkScratch(); err != nil {
		return err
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
	fromFile := c.IsSet("source-ddl")
	if fromFile {
		if s.Draft {
			return nil, fmt.Errorf("file input requires source scratch")
		}
		// A file needs no metadata credential. If metadata trust was supplied,
		// it still declares a protected server and cannot be silently ignored.
		if !reflect.ValueOf(labs.Metadata).IsZero() && (labs.Metadata.Check() != nil ||
			!labs.Labs.Protects(labs.Metadata.Resource, labs.Metadata.Route.Address)) {
			return nil, fmt.Errorf("file rehearsal must preserve the declared metadata server protection")
		}
		if err := labs.checkDestination(cfg, false); err != nil {
			return nil, err
		}
	} else if err := labs.checkCreate(cfg, s.Draft); err != nil {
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
		if err := checkAIStatePath(c, cfg.Source.Password, labs, dataDir); err != nil {
			return nil, err
		}
	}
	signer, err := readEvidenceSigner(c.String("evidence-key"))
	if err != nil {
		return nil, err
	}
	var directory *secrets.Config
	var scratch configuredScratch
	var output *aiOutput
	var closers []func()
	if !s.Draft && c.IsSet("out") && c.String("out") != "" {
		output, err = openAIOutput(c, cfg, labs, dataDir)
		if err != nil {
			return nil, err
		}
		closers = append(closers, func() { _ = output.root.Close() })
	}
	backend := &aiCreateBackend{output: output, close: func() {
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
		if !s.Draft {
			for _, role := range []config.MigrationRole{translator, tester} {
				if s.Verify && role == (config.MigrationRole{}) {
					continue // no translator in a deterministic verification
				}
				provider, _, err := namedMigrationProvider(directory, role.Provider)
				if err != nil {
					return migration.Dependencies{}, err
				}
				if file := aiFileRef.FindStringSubmatch(provider.APIKey); len(file) == 2 {
					protected := []string{file[1]}
					if output != nil && requireSeparateAIPath(output.path, protected) != nil {
						return migration.Dependencies{}, configError("verified output must be separate from provider credentials")
					}
					for _, state := range aiStatePaths(c, dataDir) {
						if requireSeparateAIPath(state, protected) != nil {
							return migration.Dependencies{}, configError("AI history state must be separate from provider credentials")
						}
					}
				}
			}
		}
		var source migration.CatalogReader
		if !fromFile {
			password, err := resolveAIReference(cfg.Source.Password)
			if err != nil {
				return migration.Dependencies{}, err
			}
			source, err = edge.source(migration.NativeMetadataOptions{Trust: labs.Metadata, Password: password,
				Include: cfg.Migration.IncludeTables, Exclude: cfg.Migration.ExcludeTables})
			if err != nil {
				return migration.Dependencies{}, err
			}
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
		var a migration.Model
		if !s.Verify {
			a, err = model(translator, p.Translator)
			if err != nil {
				return migration.Dependencies{}, err
			}
		}
		b, err := model(tester, p.TestAuthor)
		if err != nil {
			return migration.Dependencies{}, err
		}
		files, err := migration.NewFileArtifacts(dataDir, signer)
		if err != nil {
			return migration.Dependencies{}, err
		}
		var artifacts migration.ArtifactStore = files
		var rehearsal migration.ScratchFactory = migration.DraftValidator{}
		if !s.Draft {
			rehearsal = scratch
			kind := "ai_plan"
			if s.Verify {
				kind = "deterministic_verify"
			}
			artifacts = &aiHistoryStore{files: files, dataDir: dataDir, stateFile: c.String("state-file"), profile: profile, kind: kind}
		}
		return migration.Dependencies{Translator: a, TestAuthor: b, Source: source, Scratch: rehearsal, Artifacts: artifacts}, nil
	}
	return backend, nil
}

type aiOutput struct {
	root     *os.Root
	path     string
	original os.FileInfo
}

func openAIOutput(c *cli.Context, cfg *config.Config, labs operatorLabs, dataDir string) (_ *aiOutput, err error) {
	path, err := filepath.Abs(c.String("out"))
	if err != nil {
		return nil, err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("verified output parent is unavailable")
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = root.Close()
		}
	}()
	name := filepath.Base(path)
	original, err := aiOutputEntry(root, name)
	if err != nil {
		return nil, err
	}
	output := &aiOutput{root: root, path: filepath.Join(parent, name), original: original}
	db := filepath.Join(dataDir, "migrate.db")
	protected := append(aiProtectedFiles(c, cfg.Source.Password, labs), c.String("state-file"), db, db+"-wal", db+"-shm", db+"-journal")
	if err := requireSeparateAIPath(output.path, protected); err != nil {
		return nil, err
	}
	for _, dir := range []string{filepath.Join(dataDir, "runs"), labs.JournalDirectory} {
		if pathWithin(dir, output.path) {
			return nil, fmt.Errorf("verified output must be separate from evidence and leases")
		}
	}
	return output, nil
}

func aiProtectedFiles(c *cli.Context, sourcePassword string, labs operatorLabs) []string {
	configPath, _ := configPathOf(c)
	protected := []string{configPath, c.String("source-ddl"), c.String("lab-trust"), c.String("evidence-key"), c.String("verify-key"), secrets.GetSecretsPath()}
	for _, ref := range []string{sourcePassword, labs.SourceCredentials.Builder, labs.SourceCredentials.Writer,
		labs.TargetCredentials.Builder, labs.TargetCredentials.Writer} {
		if file := aiFileRef.FindStringSubmatch(ref); len(file) == 2 {
			protected = append(protected, file[1])
		}
	}
	return protected
}

func aiStatePaths(c *cli.Context, dataDir string) []string {
	if state := c.String("state-file"); state != "" {
		return []string{state}
	}
	db := filepath.Join(dataDir, "migrate.db")
	return []string{db, db + "-wal", db + "-shm", db + "-journal"}
}

func checkAIStatePath(c *cli.Context, sourcePassword string, labs operatorLabs, dataDir string) error {
	bundle := c.String("bundle")
	bundleScope := bundle
	if bundle != "" {
		// A standalone copy can have history elsewhere in the same directory.
		// When replaying bundle.json in a published run, protect its siblings too.
		abs, err := canonicalLocalPath(bundle)
		if err != nil {
			return err
		}
		parent := filepath.Dir(abs)
		if strings.EqualFold(filepath.Base(abs), "bundle.json") {
			if _, err := os.Lstat(filepath.Join(parent, "manifest.json")); err == nil {
				bundleScope = parent
			} else if !os.IsNotExist(err) {
				return err
			}
		}
	}
	protected := append(aiProtectedFiles(c, sourcePassword, labs), bundle)
	scopes := []string{filepath.Join(dataDir, "runs"), labs.JournalDirectory, bundleScope}
	for _, state := range aiStatePaths(c, dataDir) {
		if info, err := os.Lstat(state); err == nil && info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("AI history state path must not be a symlink")
		} else if err != nil && !os.IsNotExist(err) {
			return err
		}
		path, err := canonicalLocalPath(state)
		if err != nil {
			return err
		}
		if err := requireSeparateAIPath(path, protected); err != nil {
			return fmt.Errorf("AI history state must be separate from configuration, trust, evidence and credentials")
		}
		for _, scope := range scopes {
			if pathWithin(scope, path) {
				return fmt.Errorf("AI history state must be separate from evidence and leases")
			}
		}
	}
	return nil
}

func pathWithin(dir, path string) bool {
	if dir == "" {
		return false
	}
	actual, err := canonicalLocalPath(dir)
	if err != nil {
		return false
	}
	dirInfo, err := os.Stat(actual)
	for {
		// A future evidence or journal directory may be created before the
		// state write. Reserve names that could then resolve to that directory.
		if path == actual || (os.IsNotExist(err) && strings.EqualFold(path, actual)) {
			return true
		}
		if err == nil {
			info, statErr := os.Stat(path)
			if statErr == nil && os.SameFile(dirInfo, info) {
				return true
			}
		}
		parent := filepath.Dir(path)
		if parent == path {
			return false
		}
		path = parent
	}
}

func canonicalLocalPath(path string) (string, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	var suffix string
	for {
		if resolved, err := filepath.EvalSymlinks(path); err == nil {
			return filepath.Join(resolved, suffix), nil
		} else if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(path)
		if parent == path {
			return "", fmt.Errorf("could not resolve existing parent of local path")
		}
		suffix = filepath.Join(filepath.Base(path), suffix)
		path = parent
	}
}

func requireSeparateAIPath(path string, protected []string) error {
	path, err := canonicalLocalPath(path)
	if err != nil {
		return err
	}
	info, err := os.Stat(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, file := range protected {
		if file == "" {
			continue
		}
		actual, err := canonicalLocalPath(file)
		if err != nil {
			return err
		}
		other, err := os.Stat(actual)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		// Missing paths have no file identity. Reserve case variants that
		// could resolve to the same entry once history creates it.
		if actual == path || (info == nil && other == nil && strings.EqualFold(path, actual)) ||
			(info != nil && other != nil && os.SameFile(info, other)) {
			return fmt.Errorf("verified output may not replace configuration, trust, keys, credentials or state")
		}
	}
	return nil
}

func aiOutputEntry(root *os.Root, name string) (os.FileInfo, error) {
	info, err := root.Lstat(name)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("verified output must be a regular file")
	}
	return info, nil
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
	historyFailed                     bool
}

func (s *aiHistoryStore) Save(ctx context.Context, id, raw string) error {
	if err := s.files.Save(ctx, id, raw); err != nil {
		return err
	}
	s.historyFailed = s.saveHistory(id, raw) != nil
	return nil
}

func (s *aiHistoryStore) saveHistory(id, raw string) error {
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
	if r.Outcome == migration.VerifiedForSuite {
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
