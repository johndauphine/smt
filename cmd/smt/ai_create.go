package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"github.com/johndauphine/smt/experimental/migration"
	"github.com/johndauphine/smt/internal/config"
	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/exitcodes"
	"github.com/johndauphine/smt/internal/logging"
	"github.com/johndauphine/smt/internal/secrets"
	"github.com/urfave/cli/v2"
)

// Dependencies are constructed after selection. Focused tests may inject
// the original scripted backend directly.
type aiCreateBackend struct {
	close     func()
	output    *aiOutput
	directory *secrets.Config // caller-supplied route metadata
	describe  func(context.Context, config.MigrationRole) (migration.ProviderRoute, error)
	attest    func(context.Context, *config.Config) (migration.LabIdentity, migration.LabIdentity, error)
	setup     func(context.Context, *config.Config, config.MigrationRole, config.MigrationRole, migration.Preflight) (migration.Dependencies, error)
}

func configError(message string) error {
	return exitcodes.NewExitError(fmt.Errorf("%s", message), exitcodes.ConfigError)
}

func runCreateWith(c *cli.Context, backend *aiCreateBackend) error {
	return runCreateRuntime(c, backend, realAIRuntime())
}

func runCreateRuntime(c *cli.Context, backend *aiCreateBackend, edge aiRuntimeIO) error {
	selection := migration.Selection{
		Override: migration.GenerationMode(c.String("generation")), Draft: c.Bool("draft-only"),
		Apply: c.Bool("apply"), ApplySuggested: c.Bool("apply-suggested"),
		InteractiveUI: c.Bool("deterministic-ui") || os.Getenv("SMT_CREATE_FROM_TUI") == "1", AllowCloud: c.Bool("allow-cloud"),
		Verify: c.Bool("verify"),
	}
	if err := selection.CheckApplyFlags(); err != nil {
		return configError(err.Error())
	}
	if selection.ApplySuggested {
		fmt.Fprintln(c.App.ErrWriter, "Warning: --apply-suggested is deprecated and for preview only. Review unverified expressions manually. Use --generation hybrid for supported scratch verification.")
	}
	profile := c.String("profile")
	var path string
	var raw []byte
	var err error
	if profile != "" {
		reader := edge.profiles
		if reader == nil {
			reader = readProfile
		}
		raw, err = reader(profile)
	} else {
		path, _ = configPathOf(c)
		raw, err = config.ReadFile(path, config.LoadOptions{})
	}
	if err != nil {
		return err
	}
	intent, err := config.InspectCreateGeneration(raw)
	if err != nil {
		return configError(err.Error())
	}
	selection.ConfigMode, selection.Configured = migration.GenerationMode(intent.Mode), intent.Migration != nil
	// Old files may use the legacy template loader for deterministic
	// settings. Templates cannot select AI or override the AI safety gates.
	templatedMode := !selection.Configured && strings.Contains(intent.Mode, "${")
	if templatedMode {
		selection.ConfigMode = migration.Deterministic
	}
	mode, err := migration.ResolveSelection(selection)
	// Record how the mode was chosen. Mode names and booleans only: the
	// configuration itself may hold credentials and is never logged.
	logging.Debug("create generation mode: config=%q override=%q configured=%t tui=%t verify=%t resolved=%q err=%v",
		selection.ConfigMode, selection.Override, selection.Configured, selection.InteractiveUI, selection.Verify, mode, err)
	if err != nil {
		return configError(err.Error())
	}
	fromFile := c.IsSet("source-ddl")
	if fromFile && mode == migration.Hybrid {
		// Hybrid renders its source copy from a live catalog (phase 3).
		return configError("--source-ddl is unavailable in hybrid generation. Use --generation ai for a source file")
	}
	if fromFile && (mode == migration.Deterministic || selection.Draft || c.IsSet("source-schema") || c.String("source-ddl") == "") {
		return configError("--source-ddl requires AI rehearsal, a file and no --source-schema")
	}
	// --verify keeps the deterministic mode but takes the AI rehearsal path
	// below: SMT's renderer writes the candidate and the configured test
	// author writes the suite. Nothing is written to or applied on the target.
	if mode == migration.Deterministic && !selection.Verify {
		cfg, err := config.LoadBytes(raw)
		if err != nil {
			return err
		}
		// A templated mode was provisionally treated as deterministic above.
		// Now that it is expanded, resolve again with the real value, so a
		// template that names an AI mode (ai or hybrid), which templates
		// cannot enrol, is refused rather than silently run deterministically. Overrides and
		// the TUI keep winning exactly as they do for a literal mode. This
		// still runs before any pool, credential use or model call.
		if templatedMode {
			selection.ConfigMode = migration.GenerationMode(cfg.SchemaGeneration.Mode)
			expanded, err := migration.ResolveSelection(selection)
			logging.Debug("create generation mode after template expansion: config=%q resolved=%q err=%v",
				selection.ConfigMode, expanded, err)
			if err != nil {
				return configError(err.Error())
			}
			if expanded != migration.Deterministic {
				// Unreachable today: templates cannot enrol AI (no
				// ai_migration block) and validation refuses a bare ai mode.
				return configError("a templated schema_generation.mode cannot select AI generation")
			}
		}
		if err := applyFidelityOverride(c, cfg); err != nil {
			return err
		}
		if selection.Configured {
			fmt.Fprintln(c.App.Writer, "Generation mode deterministic selected")
		}
		return runDeterministicCreate(c, cfg, profile, path)
	}
	readConfig := config.RawAIConfig
	if fromFile {
		readConfig = config.RawAIFileConfig
	}
	cfg, err := readConfig(raw)
	if err != nil {
		return configError(err.Error())
	}
	if err := applyFidelityOverride(c, cfg); err != nil {
		return configError("invalid fidelity profile")
	}
	if c.IsSet("source-schema") {
		cfg.Source.Schema = c.String("source-schema")
	}
	if c.IsSet("target-schema") {
		cfg.Target.Schema = c.String("target-schema")
	}
	selection.LegacyAI = cfg.AIReview.DiagnoseFailures || enabled(cfg.AIReview.Enabled) || enabled(cfg.AIReview.SuggestFixes)
	selection.NonLegacyFidelity = cfg.SchemaGeneration.FidelityProfile != "" && cfg.SchemaGeneration.FidelityProfile != "legacy"
	selection.LossyFallback = cfg.SchemaGeneration.UnknownTypePolicy != "" && cfg.SchemaGeneration.UnknownTypePolicy != "fail"
	if _, err := migration.ResolveSelection(selection); err != nil {
		return configError(err.Error())
	}
	if !selection.Draft {
		if err := checkScratchOptions(cfg); err != nil {
			return configError(err.Error())
		}
	}
	var sourceDDL string
	if fromFile {
		input, err := readOperatorFile(c.String("source-ddl"), migration.MaxSourceDDLBytes, false)
		if err != nil {
			return configError("source DDL must be a readable, regular SQL file within the size limit")
		}
		sourceDDL = string(input)
		if err := migration.ValidateSourceDDL(cfg.Source.Type, sourceDDL); err != nil {
			return configError("source DDL refused: " + err.Error())
		}
	}
	if backend == nil {
		backend, err = configuredCreate(c, cfg, selection, edge, profile)
		if err != nil {
			return configError(err.Error())
		}
	}
	if backend.close != nil {
		defer backend.close()
	}

	ctx, cancel := withSignalCancel(c.Context, c.Duration("shutdown-timeout"))
	defer cancel()
	return runAICreate(ctx, c, backend, cfg, selection, sourceDDL)
}

func enabled(value *bool) bool { return value != nil && *value }

func checkScratchOptions(cfg *config.Config) error {
	ai := cfg.AIMigration
	if ai.Scratch.Source == "" || ai.Scratch.Target == "" {
		return fmt.Errorf("both scratch connections are required for rehearsal. Use --generation ai --draft-only for an inert draft")
	}
	for _, pair := range []struct {
		ref, engine string
	}{{ai.Scratch.Source, cfg.Source.Type}, {ai.Scratch.Target, cfg.Target.Type}} {
		conn, present := ai.Connections[pair.ref]
		if !present {
			continue
		}
		if driver.Canonicalize(conn.Type) != pair.engine {
			return fmt.Errorf("scratch connection must use the same engine as its role")
		}
		if strings.Contains(conn.Host+conn.Database+conn.Schema+conn.User, "${") {
			return fmt.Errorf("scratch identity fields must be configured expressly")
		}
		if sameDatabase(conn, cfg.Source.Type, cfg.Source.Host, cfg.Source.Database) ||
			sameDatabase(conn, cfg.Target.Type, cfg.Target.Host, cfg.Target.Database) {
			return fmt.Errorf("scratch overlaps a configured source or deployment database")
		}
	}
	return nil
}

func sameDatabase(conn config.ScratchConnection, engine, host, database string) bool {
	canonicalHost := func(s string) string { return strings.TrimSuffix(strings.ToLower(s), ".") }
	return host != "" && engine == driver.Canonicalize(conn.Type) &&
		canonicalHost(host) == canonicalHost(conn.Host) && strings.EqualFold(database, conn.Database)
}

func runAICreate(ctx context.Context, c *cli.Context, backend *aiCreateBackend, cfg *config.Config, s migration.Selection, sourceDDL string) error {
	translator, tester := cfg.AIMigration.Roles()
	// The selection was checked before this call; resolving it again is
	// pure and tells the plain AI and hybrid paths apart.
	mode, err := migration.ResolveSelection(s)
	if err != nil {
		return configError(err.Error())
	}
	p := migration.Preflight{Disclosure: migration.Disclosure{LocalOnly: !s.AllowCloud}}
	if s.Verify {
		// SMT's renderer writes the candidate: the translator role is never
		// described, contacted or given credentials, and its route stays
		// empty so Verify can refuse any translator.
		translator = config.MigrationRole{}
	}
	for i, role := range []config.MigrationRole{translator, tester} {
		if s.Verify && i == 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		var route migration.ProviderRoute
		var err error
		if backend.describe != nil {
			route, err = backend.describe(ctx, role)
		} else {
			route, err = describeMigrationRole(backend.directory, role)
		}
		if err != nil {
			return configError("migration role provider alias or capability is unavailable")
		}
		origin, local, err := migration.ProviderOrigin(route)
		if err != nil || (!local && !s.AllowCloud) {
			return configError("migration role route is invalid or requires --allow-cloud")
		}
		if route.Kind != "" {
			endpoint, _, err := migration.ModelEndpoint(route.Kind, route)
			if err != nil {
				return configError("migration provider endpoint is invalid")
			}
			if !local {
				p.Disclosure.AllowedEndpoints = append(p.Disclosure.AllowedEndpoints, endpoint)
			}
		}
		if !local {
			p.Disclosure.AllowedOrigins = append(p.Disclosure.AllowedOrigins, origin)
		}
		if i == 0 {
			p.Translator = route
		} else {
			p.TestAuthor = route
		}
	}
	if !s.Draft {
		source, target, err := backend.attest(ctx, cfg)
		if err != nil {
			return configError("scratch attestation failed")
		}
		p.SourceScratch, p.TargetScratch = source, target
	}
	if err := checkCreatePreflight(p, cfg, s); err != nil {
		return configError(err.Error())
	}
	// Only safe route properties reach logs, even if an injected descriptor
	// supplies an unexpected model name.
	if s.Verify {
		fmt.Fprintln(c.App.Writer, "Generation mode deterministic selected. Verifying the renderer's output in scratch. Nothing is applied.")
	} else {
		fmt.Fprintf(c.App.Writer, "Generation mode %s selected\n", mode)
	}
	if mode == migration.Hybrid {
		fmt.Fprintln(c.App.Writer, "Hybrid: SMT's renderer writes the DDL and the translator writes only the fragments it refuses. Nothing is applied.")
	}
	fmt.Fprintf(c.App.Writer, "Schema scope %q to %q. Include tables %q. Exclude tables %q.\n",
		cfg.Source.Type, cfg.Target.Type, cfg.Migration.IncludeTables, cfg.Migration.ExcludeTables)
	if sourceDDL != "" {
		fmt.Fprintln(c.App.Writer, "Using the supplied DDL in source scratch. No live source connection.")
	}
	if s.Draft {
		fmt.Fprintln(c.App.Writer, "Draft only. The proposal receives static checks and no rehearsal.")
	}
	for i, route := range []migration.ProviderRoute{p.Translator, p.TestAuthor} {
		endpoint := routeLabel(route)
		label := "translator"
		if i == 1 {
			label = "test_author"
		} else if s.Verify {
			fmt.Fprintln(c.App.Writer, "translator unused: SMT's deterministic renderer writes the candidate")
			continue
		}
		fmt.Fprintf(c.App.Writer, "%s uses %s at %s\n", label, safeModelLabel(route.Model), endpoint)
	}
	deps, err := backend.setup(ctx, cfg, translator, tester, p)
	if err != nil {
		var categorized *exitcodes.ExitError
		if errors.As(err, &categorized) {
			return err
		}
		return configError("migration role credentials or planning dependencies are unavailable")
	}
	version := p.TargetScratch.Version
	if s.Draft {
		version = cfg.AIMigration.TargetVersion
	}
	var required []migration.Operation
	for _, operation := range cfg.AIMigration.RequiredOperations {
		required = append(required, migration.Operation(operation))
	}
	request := migration.Request{
		SourceDDL: sourceDDL,
		RunID:     uuid.NewString(), SourceEngine: cfg.Source.Type, TargetEngine: cfg.Target.Type,
		TargetProfile: migration.EngineProfile{Engine: cfg.Target.Type, Version: version},
		Scope:         migration.Scope{Required: required}, MaxAttempts: cfg.AIMigration.MaxAttempts,
		MaxTestRepairs:  cfg.AIMigration.MaxTestRepairs,
		MaxOutputTokens: cfg.AIMigration.MaxOutputTokens, Draft: s.Draft, DDLPolicy: migration.DDLPolicy(cfg.AIMigration.DDLPolicy), Preflight: &p,
	}
	var result migration.Result
	if s.Verify {
		// One candidate, no correction loop: the renderer's bytes either
		// verify or they do not. Verify renders them in-package from the
		// checked catalog; the CLI supplies no script and no names.
		request.MaxAttempts = 1
		result, err = migration.Verify(ctx, migration.VerifyRequest{Request: request, CandidateAuthor: migration.DeterministicAuthor},
			migration.VerifyDependencies{TestAuthor: deps.TestAuthor, Source: deps.Source, Scratch: deps.Scratch, Artifacts: deps.Artifacts})
	} else if mode == migration.Hybrid {
		result, err = migration.PlanHybrid(ctx, request, deps)
	} else {
		result, err = migration.Plan(ctx, request, deps)
	}
	writeAIReport(c.App.Writer, result.Bundle.Report, result.Bundle.Hybrid)
	migration.WriteEvidenceFindings(c.App.Writer, result.Bundle)
	if result.Digest != "" {
		fmt.Fprintf(c.App.Writer, "Evidence SHA-256 %s\n", result.Digest)
	}
	if err != nil {
		return aiOperationError(err)
	}
	if err := aiHistoryError(deps.Artifacts); err != nil {
		return err
	}
	switch result.Bundle.Report.Outcome {
	case migration.DraftOnly:
		return nil
	case migration.VerifiedForSuite:
		return backend.output.write(result.Bundle)
	default:
		if s.Verify {
			return exitcodes.NewExitError(fmt.Errorf("the deterministic renderer's output did not verify its declared scope"), exitcodes.ValidationError)
		}
		return exitcodes.NewExitError(fmt.Errorf("AI migration did not verify its declared scope"), exitcodes.ValidationError)
	}
}

// checkCreatePreflight checks disclosure consent and the attested lab pair.
// A deterministic verification has no translator route, so only the test
// author's route is checked; Verify itself refuses any translator route.
func checkCreatePreflight(p migration.Preflight, cfg *config.Config, s migration.Selection) error {
	if !s.Verify {
		return p.Check(cfg.Source.Type, cfg.Target.Type, s.Draft)
	}
	if err := p.Disclosure.Check(p.TestAuthor); err != nil {
		return err
	}
	return migration.CheckLabPair(p.SourceScratch, p.TargetScratch, cfg.Source.Type, cfg.Target.Type)
}

var modelLabel = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$`)

func safeModelLabel(model string) string {
	if modelLabel.MatchString(model) {
		return model
	}
	return "[unavailable]"
}
