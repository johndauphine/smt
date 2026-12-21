package migration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/johndauphine/smt/internal/ddl"
	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/logging"
)

const translatorInstructions = `Return raw SQL for a complete target CREATE script for the empty scratch namespace. On correction return the entire replacement.
Use the exact physical names supplied for all tables, columns, constraints and indexes. Resolve each logical name by table and object kind. Physical names take precedence even when they differ from source names. Keep object names unqualified. End each statement with a semicolon.
Preserve column order. Declare nullability explicitly for every ordinary column, including columns with defaults. Preserve identity generation mode, seed and increment and all foreign key column pairs and actions. Compare the whole replacement to the source again after a correction.
Use CREATE TABLE, ALTER TABLE ADD CONSTRAINT, and CREATE [UNIQUE] INDEX on named columns. Declare primary, unique, foreign and check constraints as named table-level CONSTRAINT clauses. Define referenced tables before their foreign keys. Checks may join column-to-numeric-literal comparisons with AND.
Use the target's integer types or DECIMAL/NUMERIC with explicit precision and scale. Defaults may be numeric literals or NULL. Preserve column and object semantics. Omit comments, Markdown, batch separators and session commands. No data statements, functions, triggers or schema creation.`

const testAuthorInstructions = `Return raw JSON only: {"cases":[{"id":"example_case","steps":[...]}]}. Use 1 to %d cases with unique IDs matching [a-z][a-z0-9_]{0,63}, 1 to %d steps each, and at most %d KiB of UTF-8 JSON. Use exact source table and column names.
Each step has "op" and "table". "insert" takes "values". "update" needs nonempty "values" and "where". "delete" needs only a nonempty "where". Predicates combine equality comparisons with AND.
Values can be null, plain decimal JSON numbers (no exponent), tagged signed 64-bit integers such as {"bind":"int64","value":"9007199254740993"}, or {"from":"SOURCE_TABLE","column":"SOURCE_COLUMN"} to read a column from exactly one earlier insert into that table in the same case.
Cover each required operation successfully on every source table. Start with a checklist of every table and required operation. Include direct successful updates and deletes on EACH table when requested. A cascade is not a direct write. Use predicates that match an existing row and change an ordinary column to a different value on updates.
Every case starts empty. Insert prerequisite parents in the same case, even when insert is outside the required scope. Supply all required ordinary fields without defaults. Omit generated identity columns during setup and positive inserts. Use references to the actual inserted keys, including every component of composite relationships. Never guess generated values. Keep the setup valid. Put each intentional rejection at the final step of a separate case. Include boundary and rejection probes after positive coverage. Supply neither SQL nor expected results. On repair return a complete new suite.`

const mapFields = ` Use objects mapping column names to values for "values" and "where". An empty object requests insert defaults.`
const listFields = ` Use arrays of {"column":"SOURCE_COLUMN","value":...} for "values" and "where". Each column occurs once per array. An empty array requests insert defaults.`

const typedAuthorInstructions = ` Do not assign computed columns on inserts or updates. For supported typed columns, use {"bind":"text","value":"example"} for Unicode text, bytes for binary (lowercase even-length hex), date (YYYY-MM-DD), time (HH:MM:SS), local_timestamp for DATETIME, DATETIME2 or TIMESTAMP (YYYY-MM-DDTHH:MM:SS) boolean ("true" or "false") for boolean, bit and tinyint(1) columns, and offset_timestamp for TIMESTAMP WITH TIME ZONE or DATETIMEOFFSET (YYYY-MM-DDTHH:MM:SS with Z or an explicit offset such as +05:30, at most ±14:00; compared as an instant). Use ordinary JSON decimal numbers for approximate numbers. Bind ENUM as one listed text label and SET as comma-separated labels in declaration order. Bind fixed CHAR codes as exactly the declared length of uppercase letters and digits. Bind native UUIDs and CHAR(36) with a UUID default as lowercase hyphenated text on every insert, even with a default. Bind JSON or JSONB as text containing valid JSON. Bind text[] and bigint[] as one-dimensional text like {red,blue} or {1,2}, using lowercase alphanumeric words other than null or signed integers. Supply exactly the declared byte length for BINARY. All tagged values are JSON strings. Dates must be real calendar dates in 1000-9999. Use at most the declared fractional precision and no time zone. Include Unicode, binary, leap day and fractional seconds where applicable. Text columns with collation "neutral" accept only lowercase ASCII letters and digits (a-z, 0-9), at most the declared length. Use checked_upper and checked_lower text in the indicated case, checked_color as a # and six hexadecimal digits and checked_email as an address like a1@example.org. Only checked fields allow those exceptions to neutral and fixed text. Other neutral columns including those with names suggesting email still take only a-z and digits. A column whose default reads the clock is compared only for whether it holds a value. Use ordinary key columns for selectors. Exercise non-null values on optional columns. Keep each case within the step limit.`

// Plan runs whole-script AI migration: the test author freezes a suite, the
// translator writes complete candidates, and each one is rehearsed in scratch
// until one matches the source or the attempt budget is spent.
func Plan(ctx context.Context, req Request, deps Dependencies) (Result, error) {
	return plan(ctx, req, deps, nil)
}

// plan is shared by Plan and Verify. A nil candidate means the translator
// writes the candidates; a non-nil candidate is rehearsed once and the
// translator role must be absent.
func plan(ctx context.Context, req Request, deps Dependencies, candidate *trustedCandidate) (Result, error) {
	if req.Draft && deps.Scratch == nil {
		deps.Scratch = DraftValidator{}
	}
	if req.Scope.Required == nil {
		req.Scope.Required = []Operation{Insert}
	}
	req.Scope.Required = slices.Clone(req.Scope.Required)
	req.TargetOverrides = slices.Clone(req.TargetOverrides)
	holdouts := make([]Case, 0, len(req.Holdouts))
	for _, holdout := range req.Holdouts {
		holdouts = append(holdouts, cloneCase(holdout))
	}
	req.Holdouts = holdouts
	controls := make([]Case, 0, len(req.Controls))
	for _, control := range req.Controls {
		controls = append(controls, cloneCase(control))
	}
	if req.MaxOutputTokens == 0 {
		req.MaxOutputTokens = 8192
	}
	r := Report{MaxOutputTokens: req.MaxOutputTokens, RunID: req.RunID, SourceEngine: req.SourceEngine, TargetEngine: req.TargetEngine,
		Required: req.Scope.Required, Untested: untested(req.Scope.Required), Outcome: Blocked}
	b := Bundle{Version: BundleVersion, Report: r, RequireAttestedReplay: req.Preflight != nil && !req.Draft}
	if candidate != nil {
		// Record the author only once it is a validated label, so a refused
		// request never carries caller text into its bundle.
		if !validCandidate(*candidate, req) {
			return finish(ctx, nil, b, &RunError{StagePreflight, "invalid_verification_candidate"})
		}
		b.Report.CandidateAuthor = candidate.author
	}
	if req.hybrid {
		// Hybrid programs skip Validate, so only a native factory, which
		// renders and checks the program itself, may run them. The target
		// names are the renderer's own, and the source copy is rendered
		// from a live catalog.
		b.Hybrid = true
		switch {
		case req.Draft:
			return finish(ctx, nil, b, &RunError{StagePreflight, "hybrid_requires_rehearsal"})
		case req.SourceDDL != "":
			return finish(ctx, nil, b, &RunError{StagePreflight, "hybrid_source_ddl_unavailable"})
		case len(req.TargetOverrides) != 0:
			return finish(ctx, nil, b, &RunError{StagePreflight, "hybrid_forbids_target_overrides"})
		case !runsPrograms(deps.Scratch):
			return finish(ctx, nil, b, &RunError{StagePreflight, "hybrid_program_requires_native_scratch"})
		}
	}
	switch req.DDLPolicy {
	case "", PlainDDL:
	case LocalRowExpression:
		return finish(ctx, nil, b, &RunError{StagePreflight, "routine_execution_capability_unavailable"})
	default:
		return finish(ctx, nil, b, &RunError{StagePreflight, "unknown_ddl_policy"})
	}
	if protected, ok := deps.Scratch.(interface{ ProtectionDigest() string }); ok {
		b.ProtectionDigest = protected.ProtectionDigest()
		if !digestHex(b.ProtectionDigest) || req.Preflight == nil || req.Draft {
			return finish(ctx, nil, b, &RunError{StagePreflight, "native_scratch_requires_attested_protection"})
		}
	}
	_, sourceOK := EngineCapabilities(req.SourceEngine)
	_, targetOK := EngineCapabilities(req.TargetEngine)
	if req.MaxAttempts == 0 {
		req.MaxAttempts = 3
	}
	if !runIDPattern.MatchString(req.RunID) || !sourceOK || !targetOK ||
		!validScope(r.Required) || req.MaxOutputTokens < 1 || req.MaxOutputTokens > 131072 || req.MaxAttempts < 1 || req.MaxAttempts > 10 ||
		req.MaxTestRepairs < 0 || req.MaxTestRepairs > 2 ||
		(deps.Source == nil) != (req.SourceDDL != "") || deps.Scratch == nil || deps.TestAuthor == nil ||
		(deps.Translator == nil) != (candidate != nil) || deps.Artifacts == nil {
		return finish(ctx, nil, b, &RunError{StagePreflight, "invalid_request_or_dependencies"})
	}
	if req.Preflight != nil {
		check := req.Preflight.Check
		if candidate != nil {
			// A translator route in a Verify run would make the evidence
			// suggest a role that never ran.
			if req.Preflight.Translator != (ProviderRoute{}) {
				return finish(ctx, nil, b, &RunError{StagePreflight, "verify_forbids_translator_route"})
			}
			check = req.Preflight.checkVerify
		}
		if err := check(req.SourceEngine, req.TargetEngine, req.Draft); err != nil {
			return finish(ctx, nil, b, &RunError{StagePreflight, "route_or_scratch_preflight_failed"})
		}
		if !req.Preflight.matchesModels(deps.Translator, deps.TestAuthor) {
			return finish(ctx, nil, b, &RunError{StagePreflight, "model_route_disagrees_with_preflight"})
		}
		if !req.Draft {
			b.ScratchLeaseDigests = scratchLeaseDigests(req.Preflight.SourceScratch, req.Preflight.TargetScratch)
		}
	}
	if req.SourceDDL != "" {
		native, ok := deps.Scratch.(*NativeScratch)
		if !ok || req.Draft || req.Preflight == nil || native.inventory.Source.Resource.Engine != req.SourceEngine {
			return finish(ctx, nil, b, &RunError{StagePreflight, "ddl_input_requires_native_source_rehearsal"})
		}
		if err := ValidateSourceDDL(req.SourceEngine, req.SourceDDL); err != nil {
			return finish(ctx, nil, b, &RunError{StagePolicy, "source_ddl_refused"})
		}
		deps.Source = ddlCatalogReader{native.runner, req.SourceDDL}
	} else if native, ok := deps.Scratch.(interface {
		ProtectsSource(ResourceIdentity, string) bool
	}); ok {
		source, ok := deps.Source.(interface {
			SourceProtection() (ResourceIdentity, string)
		})
		if !ok {
			return finish(ctx, nil, b, &RunError{StagePreflight, "source_protection_unverified"})
		}
		resource, address := source.SourceProtection()
		if !native.ProtectsSource(resource, address) {
			return finish(ctx, nil, b, &RunError{StagePreflight, "source_omitted_from_protection_inventory"})
		}
	}
	if native, ok := deps.Scratch.(*NativeScratch); ok &&
		(req.Preflight == nil || !native.checkAttestedPair(ScratchPair{req.Preflight.SourceScratch, req.Preflight.TargetScratch})) {
		return finish(ctx, nil, b, &RunError{StagePreflight, "native_scratch_requires_verified_run_attestation"})
	}

	err := runPlan(ctx, &b, deps, controls, req, candidate)
	return finish(ctx, deps.Artifacts, b, err)
}

func runPlan(ctx context.Context, b *Bundle, deps Dependencies, controls []Case, req Request, candidate *trustedCandidate) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r := &b.Report
	catalog, err := deps.Source.ReadCatalog(ctx)
	if err != nil {
		// Preserve file failure codes even if cancellation coincides with
		// unconfirmed cleanup. Never surface arbitrary adapter error text.
		if failure, ok := err.(*RunError); ok && req.SourceDDL != "" {
			return failure
		}
		return dependencyError(ctx, StagePreflight, "catalog_unavailable")
	}
	if !validCatalog(catalog, r.SourceEngine) {
		return &RunError{StagePreflight, "invalid_catalog"}
	}
	r.Tables = catalogTableNames(catalog)
	r.CatalogGaps = slices.Clone(catalog.Gaps)
	if catalog.Version == CatalogVersion {
		for _, gap := range assessFacts(catalog) {
			if !slices.Contains(r.CatalogGaps, gap) {
				r.CatalogGaps = append(r.CatalogGaps, gap)
			}
		}
	}
	if b.Hybrid {
		admitted, err := hybridAdmission(catalog)
		if err != nil || catalog.Version != CatalogVersion {
			logging.Info("hybrid run %s: catalog is outside the hybrid scope", r.RunID)
			logging.Debug("hybrid admission: %v", err)
			return &RunError{StagePreflight, "catalog_outside_hybrid_scope"}
		}
		// An admitted default's numeric-scope finding is its gap, reported
		// in r.Gaps instead.
		r.CatalogGaps = slices.DeleteFunc(r.CatalogGaps, func(g CatalogGap) bool {
			return g.Reason == "default_expression_outside_numeric_scope" && admitted[hybridSite{gaps.Default, g.Table, g.Object}]
		})
	}
	if !b.Hybrid && (candidate == nil || candidate.author != DeterministicAuthor) {
		// Typed defaults are rendered by SMT; a whole-script candidate has
		// no grammar for them.
		r.CatalogGaps = append(r.CatalogGaps, typedDefaultGaps(catalog)...)
	}
	if len(r.CatalogGaps) != 0 {
		return &RunError{StagePreflight, "catalog_capability_gap"}
	}
	// Only the workflow can opt a hybrid target into a bounded projection.
	req.TargetProfile.SharedInserts, req.TargetProfile.SharedWrites = false, false
	strictPair := typedPairAllowed(catalog, r.TargetEngine)
	if !strictPair && b.Hybrid {
		r.Limitations = sharedScopeLimits(catalog, r.TargetEngine, r.Required)
		if len(r.Limitations) > 0 {
			req.TargetProfile.SharedInserts = insertScope(r.Required)
			req.TargetProfile.SharedWrites = !req.TargetProfile.SharedInserts
		}
	}
	if !req.TargetProfile.sharedProjection() && !strictPair {
		return &RunError{StagePreflight, "typed_catalog_target_adapter_unavailable"}
	}
	describe := modelDescription
	if b.Hybrid {
		describe = hybridDescription
	}
	if _, err := describe(catalog); err != nil {
		logging.Debug("model description: %v", err)
		return &RunError{StagePreflight, "catalog_not_safe_for_model_disclosure"}
	}
	b.Catalog = cloneCatalog(catalog)

	sourceProfile := b.Catalog.Profile
	sourceProfile.Engine, sourceProfile.Namespace = r.SourceEngine, ""
	targetProfile := req.TargetProfile
	if targetProfile.Engine != "" && targetProfile.Engine != r.TargetEngine {
		return &RunError{StagePreflight, "target_compiler_engine_mismatch"}
	}
	if b.Catalog.Version != 0 && targetProfile.Version == "" {
		return &RunError{StagePreflight, "target_compiler_version_unverified"}
	}
	if b.Catalog.Version == CatalogVersion && req.Draft && !SupportedTargetVersion(r.TargetEngine, targetProfile.Version) {
		return &RunError{StagePreflight, "draft_target_version_unsupported"}
	}
	targetProfile.Engine, targetProfile.Namespace = r.TargetEngine, ""
	if candidate != nil && candidate.author == DeterministicAuthor {
		// The deterministic candidate is rendered from the checked catalog
		// before the suite is frozen, because the suite's target names are
		// the names the renderer emits.
		program, err := renderVerifyProgram(b.Catalog, targetProfile)
		if err != nil {
			return err
		}
		if !runsPrograms(deps.Scratch) {
			return &RunError{StagePreflight, "deterministic_program_requires_native_scratch"}
		}
		candidate.script, candidate.program = program.script(), program
		req.TargetOverrides = program.names
		record := currentRendererRecord(program.source, program.target)
		b.Renderer = &record
	}
	// A hybrid run renders its skeleton before the suite is frozen, for the
	// same reason: the target names are the names the renderer emits.
	var skeleton deterministicProgram
	if b.Hybrid {
		skeleton, err = renderHybridProgram(b.Catalog, targetProfile, nil)
		if err != nil {
			logging.Debug("hybrid skeleton render: %v", err)
			return &RunError{StagePreflight, "hybrid_render_failed"}
		}
		req.TargetOverrides = skeleton.names
		record := currentRendererRecord(skeleton.source, skeleton.target)
		b.Renderer = &record
		r.Gaps = gapReports(skeleton)
		logging.Info("hybrid run %s: %d gaps left to fragments", r.RunID, len(r.Gaps))
	}
	b.SourceNames, err = FreezeNames(b.Catalog, sourceProfile, nil)
	if err != nil {
		return &RunError{StagePreflight, "source_name_binding_invalid"}
	}
	b.TargetNames, err = FreezeNames(b.Catalog, targetProfile, req.TargetOverrides)
	if err != nil {
		return &RunError{StagePreflight, "target_name_binding_invalid"}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// The test author runs first. The initial translator request is built from
	// the same catalog and its own instructions, independently of the reply.
	// A connected scenario that fails on the source earns the author one
	// repair, which names only the failing step it chose (issue 261). The
	// repair adds one entry to r.TestRepairs, so the allowance grows by one
	// and the static repairs keep their own budget.
	var kept *Bundle // the suite a gap repair replaced, until the replacement proves better
	for repairs := req.MaxTestRepairs; ; repairs++ {
		cases, err := proposeTests(ctx, b, deps.TestAuthor, repairs)
		if err == nil {
			err = freezeSuite(b, controls, req, cases)
		}
		if err == nil && req.Draft {
			return planDraft(ctx, b, deps)
		}
		if err == nil {
			b.Source, b.SourceBuild, err = collectReference(ctx, deps.Scratch, b.Catalog, b.SourceNames, b.Tests, b.Hybrid)
			if err != nil {
				// Scratch, cleanup and catalog failures are not the suite's
				// fault: they stop the run even during a gap repair.
				return err
			}
		}
		spent := repairs > req.MaxTestRepairs
		retry := false
		if err == nil {
			retry, err = repairConnectedReference(b, spent)
		}
		if kept != nil {
			// The gap repair's replacement: spent, so it never retries.
			if err := keepBetterSuite(ctx, b, kept, err); err != nil {
				return err
			}
			break
		}
		if err != nil {
			return err
		}
		if !retry {
			// The one repair is shared with the gap gates (decision 9).
			kept = repairGapCoverage(b, spent)
			retry = kept != nil
		}
		if !retry {
			break
		}
	}
	if !emailEvidence(*b) {
		return &RunError{StageReference, "email_control_unconfirmed"}
	}
	r.CoverageGaps = coverage(b.Catalog, r.Required, b.Tests, b.Source)
	r.SourceCoverage = summarizeSourceCoverage(b.Catalog, b.Tests, b.Source)
	r.Counts = countCases(b.Tests, b.Source, nil, len(r.Excluded))

	steps := translationSteps{
		generate: func(feedback *Correction) (string, error) {
			candidate, err := callModel(ctx, r, deps.Translator, modelRequest(*b, Translator, feedback))
			if err != nil {
				return "", providerRunError(ctx, Translator, err)
			}
			return candidate.Content, nil
		},
		evaluate: func(script string) (Attempt, error) {
			var program *deterministicProgram
			if candidate != nil {
				program = candidate.program
			}
			a, err := evaluateAttempt(ctx, deps.Scratch, b.TargetNames, b.Catalog, b.Tests, b.Source, script, program)
			a.Counts = countCases(b.Tests, b.Source, a.Cases, len(r.Excluded))
			return a, err
		},
		decide: func(attempt Attempt) (bool, *Correction) {
			if selectAttempt(r, attempt) {
				return true, nil
			}
			feedback := correction(attempt, b.Source, b.Tests)
			if feedback != nil {
				feedback.Detail = correctionDetail(deps.Scratch, attempt, b.Catalog, b.TargetNames)
			}
			return false, feedback
		},
	}
	run := func() error { return steps.run(ctx, req.MaxAttempts, r) }
	if candidate != nil {
		run = func() error { return verifyCandidate(ctx, r, candidate.script, steps.evaluate) }
	}
	if b.Hybrid {
		run = func() error { return runHybrid(ctx, b, deps, req, skeleton) }
	}
	if err := run(); err != nil {
		return err
	}
	if r.Selected != nil {
		if err := rehearseSelection(ctx, b, deps.Scratch); err != nil {
			return err
		}
		if err := rehearseHoldouts(ctx, b, deps.Scratch, false); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// A file is frozen at admission. Reinstalling it could generate
	// different implicit constraint names (especially on SQL Server).
	// Each reference run already checked a fresh copy against that first
	// materialization. Only a live catalog can drift during translation.
	if req.SourceDDL == "" {
		latest, err := deps.Source.ReadCatalog(ctx)
		if err != nil {
			return dependencyError(ctx, StageReference, "catalog_recheck_failed")
		}
		if jsonDigest(latest) != jsonDigest(b.Catalog) {
			return &RunError{StageReference, "source_catalog_changed"}
		}
	}
	if b.Hybrid {
		r.Gaps = judgeGaps(r.Gaps, b.Tests, b.Source, selectedAttempt(*r))
	}
	r.Outcome = attemptOutcome(*r)
	if r.Holdout != nil {
		switch {
		case r.Holdout.Counts.Different > 0:
			r.Stop = "holdout_differences"
		case r.Holdout.Counts.Unverified > 0:
			r.Stop = "holdout_evidence_incomplete"
		}
	}
	return nil
}

// selectAttempt records attempt as the selection when it built with exact
// fidelity, reached behavioural comparison and improves on the current
// selection. It reports whether the run is now verified for its suite. The
// attempt must already be the last entry in r.Attempts.
func selectAttempt(r *Report, attempt Attempt) bool {
	if attempt.Build.Fidelity == FidelityPass && attempt.Stage == StageBehavior &&
		(r.Selected == nil || improves(r.Attempts[*r.Selected], attempt)) {
		i := len(r.Attempts) - 1
		r.Selected = &i
		r.Counts = attempt.Counts
	}
	return suiteOutcome(*r) == VerifiedForSuite
}

// Both Plan and the full CRM qualification use this loop. Only the evaluator
// can authorize another call. A provider or infrastructure failure is terminal.
type translationSteps struct {
	generate func(*Correction) (string, error)
	evaluate func(string) (Attempt, error)
	decide   func(Attempt) (verified bool, feedback *Correction)
}

func (steps translationSteps) run(ctx context.Context, budget int, r *Report) error {
	var feedback *Correction
	seen := make(map[string]bool)
	r.Stop = "budget_exhausted"
	for range budget {
		if err := ctx.Err(); err != nil {
			return err
		}
		r.DDLCalls++
		script, err := steps.generate(feedback)
		if err != nil {
			r.Attempts = append(r.Attempts, Attempt{Stage: StageProvider, Issue: "translator_failed"})
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		digest := sha(script)
		if len(script) > maxScriptBytes || !utf8.ValidString(script) {
			r.Attempts = append(r.Attempts, Attempt{ScriptSHA: digest, Stage: StagePolicy, Issue: "script_size_or_encoding"})
			r.Stop = "script_size_or_encoding"
			break
		}
		if seen[digest] {
			r.Attempts = append(r.Attempts, Attempt{Script: script, ScriptSHA: digest, Stage: StagePolicy, Issue: "repeated_script"})
			r.Stop = "repeated_script"
			break
		}
		seen[digest] = true

		attempt, err := steps.evaluate(script)
		r.Attempts = append(r.Attempts, attempt)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		var verified bool
		verified, feedback = steps.decide(attempt)
		if verified {
			r.Stop = "suite_matched"
			break
		}
		if feedback == nil {
			r.Stop = "no_correctable_evidence"
			break
		}
	}
	return nil
}

// A draft runs both model roles and static validation only. It has no
// selected executable artifact or behavioral score.
func planDraft(ctx context.Context, b *Bundle, deps Dependencies) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r := &b.Report
	r.DDLCalls++
	candidate, err := callModel(ctx, r, deps.Translator, modelRequest(*b, Translator, nil))
	if err != nil {
		return providerRunError(ctx, Translator, err)
	}
	script := candidate.Content
	if len(script) > maxScriptBytes || !utf8.ValidString(script) || strings.TrimSpace(script) == "" {
		return &RunError{StagePolicy, "script_size_or_encoding"}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	valid, err := deps.Scratch.Validate(ctx, ValidationRequest{Catalog: cloneCatalog(b.Catalog), Names: cloneNames(b.TargetNames), Script: script})
	if err != nil {
		return dependencyError(ctx, StagePolicy, "validation_unavailable")
	}
	if !valid {
		r.Attempts = append(r.Attempts, Attempt{Script: script, ScriptSHA: sha(script), Stage: StagePolicy, Issue: "script_refused"})
		return &RunError{StagePolicy, "script_refused"}
	}
	b.DraftScript = script
	r.Stop, r.Outcome = "rehearsal_not_run", DraftOnly
	return nil
}

// freezeSuite freezes the proposed cases and the holdouts and compiles both,
// recording the proposal's findings and counts on the report.
func freezeSuite(b *Bundle, controls []Case, req Request, cases []Case) error {
	r := &b.Report
	var err error
	r.ProposalIssues = proposalIssues(cases, b.Catalog, r.Required)
	if b.Hybrid {
		probes, finding := emailControls(b.Catalog, r.Required, cases)
		if finding.Issue != "" {
			return &RunError{StageProposal, finding.Issue}
		}
		for _, probe := range probes {
			controls = append(controls, probe.test)
		}
	}
	b.Tests, r.Excluded, err = freeze(cases, controls, b.Catalog, r.Required)
	if err != nil {
		r.Counts.Proposed, r.Counts.Excluded = len(cases), len(cases)
		return &RunError{StageProposal, err.Error()}
	}
	if err := compileFrozen(b.Tests, b.Catalog, b.SourceNames, b.TargetNames, r.Required); err != nil {
		return &RunError{StageProposal, "case_compilation_failed"}
	}
	b.Holdouts, err = freezeHoldouts(req.Holdouts, b.Tests, b.Catalog, r.Required)
	if err != nil {
		return &RunError{StageProposal, err.Error()}
	}
	if err := compileFrozen(b.Holdouts, b.Catalog, b.SourceNames, b.TargetNames, r.Required); err != nil {
		return &RunError{StageProposal, "holdout_compilation_failed"}
	}
	r.SuiteSHA = suiteDigest(b.Catalog, r.Required, b.Tests, b.Holdouts...)
	r.Counts = countCases(b.Tests, nil, nil, len(r.Excluded))
	return nil
}

// repairConnectedReference checks the connected scenario's source
// reference. A failure with one step to blame earns the author one repair:
// while spent is false it records observation-free feedback on the report
// and asks for a new proposal. Any other failure stops the run, as before.
func repairConnectedReference(b *Bundle, spent bool) (bool, error) {
	r := &b.Report
	for i, test := range b.Tests {
		if !connected(test.Case) || b.Source[i].Issue == "" {
			continue
		}
		feedback, ok := connectedRepair(test.Case, b.Source[i], connectedLayout(b.Catalog, r.Required))
		if spent || !ok {
			return false, &RunError{StageReference, b.Source[i].Issue}
		}
		logging.Info("run %s: connected scenario failed on the source; asking the test author for one repair", r.RunID)
		// The reference issue stays in the evidence and this log, never in
		// the feedback, so an adapter defect routed around is still visible.
		logging.Debug("connected repair: reference issue %s, table step %d, operation %s", b.Source[i].Issue, feedback.Step, feedback.Operation)
		r.TestRepairs = append(r.TestRepairs, feedback)
		discardSuite(b, b.Source[i].Issue)
		return true, nil
	}
	return false, nil
}

func modelRequest(b Bundle, role Role, feedback *Correction) ModelRequest {
	describe := modelDescription
	if b.Hybrid {
		describe = hybridDescription
	}
	description, _ := describe(b.Catalog)
	r := ModelRequest{ProtocolVersion: modelProtocolVersion, MaxOutputTokens: b.Report.MaxOutputTokens, Role: role, SourceDescription: description,
		TargetEngine: b.Report.TargetEngine}
	if role == TestAuthor {
		if layout := proposalLayout(b.Catalog, b.Report.Required); len(layout) > 0 {
			r.Instructions = connectedPrompt(layout)
		} else {
			r.Instructions = fmt.Sprintf(testAuthorInstructions, maxCases, maxSteps, maxProposalBytes>>10)
			r.Instructions += " Use a small set of complete cases covering direct writes on every table first, then targeted rejection cases that violate just one rule at the final step."
		}
		r.RequiredActions = slices.Clone(b.Report.Required)
		if b.Hybrid {
			// The author learns each gap by source name, never its fill.
			if r.TestGaps = testGaps(b.Report.Gaps); len(r.TestGaps) > 0 {
				r.Instructions += gapCoverageInstructions
			}
		}
		if hasTypedColumns(b.Catalog) {
			r.Instructions += typedAuthorInstructions
			if b.TargetNames.Profile.sharedProjection() {
				r.Instructions += sharedAuthorInstructions
				if b.TargetNames.Profile.SharedWrites {
					r.Instructions += sharedMutationInstructions(b.Catalog)
				}
			}
		}
	} else {
		r.Instructions = fmt.Sprintf("%s Stay within %d KiB of SQL and %d lexical tokens.",
			translatorInstructions, maxScriptBytes>>10, maxDDLTokens)
		switch r.TargetEngine {
		case "mssql":
			r.Instructions += " Quote identifiers with brackets and declare identity as IDENTITY(seed, increment)."
		case "postgres":
			r.Instructions += " Double-quote identifiers. Use GENERATED ALWAYS or GENERATED BY DEFAULT AS IDENTITY, with explicit source-equivalent options."
		case "mysql":
			r.Instructions += " Quote identifiers with backticks. Each MySQL primary key has the physical constraint name PRIMARY. Use the supplied binding, including that name, on its own table. Use only CREATE TABLE statements in parent-first order. Put every foreign key constraint and every secondary INDEX name (columns) inside its CREATE TABLE. No ALTER TABLE, standalone indexes, AUTO_INCREMENT, ENGINE or table options."
		}
		if hasTypedColumns(b.Catalog) {
			r.Instructions += " Declare each text column with collation neutral with its shown length and no COLLATE clause as "
			switch r.TargetEngine {
			case "postgres":
				r.Instructions += "VARCHAR(n), or TEXT when its length is unbounded."
			case "mysql":
				r.Instructions += "VARCHAR(n) CHARACTER SET utf8mb4, or LONGTEXT CHARACTER SET utf8mb4 when its length is unbounded."
			case "mssql":
				r.Instructions += "NVARCHAR(n), or NVARCHAR(MAX) when its length is unbounded."
			}
			r.Instructions += " Declare each boolean column as "
			switch r.TargetEngine {
			case "postgres":
				r.Instructions += "BOOLEAN."
			case "mysql":
				r.Instructions += "TINYINT(1)."
			case "mssql":
				r.Instructions += "BIT."
			}
			r.Instructions += " Preserve DATE, exact fractional precision and all nullability. No typed defaults. For large Unicode text that is not neutral, binary and local timestamps use exactly these target declarations respectively: "
			switch r.TargetEngine {
			case "postgres":
				r.Instructions += `TEXT COLLATE pg_catalog."C", BYTEA, TIMESTAMP(p) WITHOUT TIME ZONE. Preserve any PostgreSQL VARCHAR bounds and TIME(p) WITHOUT TIME ZONE. Declare offset timestamps as TIMESTAMP(p) WITH TIME ZONE.`
			case "mysql":
				r.Instructions += "LONGTEXT CHARACTER SET utf8mb4 COLLATE " + mysqlTextCollation + ", LONGBLOB, DATETIME(p)."
			case "mssql":
				r.Instructions += "NVARCHAR(MAX) COLLATE " + sqlServerTextCollation + ", VARBINARY(MAX), DATETIME2(p). Declare offset timestamps as DATETIMEOFFSET(p)."
			}
		}
		r.TargetNames = slices.Clone(b.TargetNames.Names)
		r.TargetProfile = b.TargetNames.Profile
		r.Correction = feedback
	}
	return r
}

func callModel(ctx context.Context, report *Report, model Model, request ModelRequest) (ModelResponse, error) {
	response, err := model.Generate(ctx, request)
	// Hosted clients provide safe fixed fields. Caller-injected clients
	// contribute only bounded labels, the role and numerical accounting.
	call := response.Call
	call.Role = request.Role
	if !modelIdentifier.MatchString(call.Model) {
		call.Model = ""
	}
	if !modelIdentifier.MatchString(call.ReportedModel) {
		call.ReportedModel = ""
	}
	failure := call.Failure
	switch call.Finish {
	case "", "completed", "stop":
	case "incomplete", "length":
		if failure == "" {
			failure = ProviderTruncated
		}
	default:
		call.Finish = ""
		if failure == "" {
			failure = ProviderInvalidReply
		}
	}
	var provider *ProviderError
	switch {
	case errors.As(err, &provider) && provider != nil:
		call.Failure = checkedProviderFailure(provider.Kind)
		err = &ProviderError{Kind: call.Failure, Status: provider.Status}
	case err != nil:
		call.Failure = ProviderUnavailable
	case failure != "":
		call.Failure = checkedProviderFailure(failure)
		err = &ProviderError{Kind: call.Failure}
	}
	report.ModelCalls = append(report.ModelCalls, call)
	return response, err
}

func checkedProviderFailure(failure ProviderFailure) ProviderFailure {
	switch failure {
	case ProviderPolicy, ProviderCredential, ProviderRateLimited, ProviderBilling, ProviderModelAccess, ProviderContextLength, ProviderUnavailable,
		ProviderCancelled, ProviderTimeout, ProviderTruncated, ProviderRefused, ProviderInvalidReply:
		return failure
	default:
		return ProviderInvalidReply
	}
}

func providerRunError(ctx context.Context, role Role, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var provider *ProviderError
	if errors.As(err, &provider) && provider != nil {
		return &RunError{StageProvider, string(role) + "_" + string(provider.Kind)}
	}
	return &RunError{StageProvider, string(role) + "_failed"}
}

func correction(attempt Attempt, refs []ReferenceResult, tests []FrozenCase) *Correction {
	msg := &Correction{PreviousScript: attempt.Script, Stage: attempt.Stage, Issue: attempt.Issue}
	switch attempt.Stage {
	case StagePolicy, StageBuild:
		return msg
	case StageStructure, StageBehavior:
		for i, c := range attempt.Cases {
			if c.Control || matched(c.Verdict) || c.Verdict == Unverified {
				continue
			}
			msg.CaseID, msg.Step, msg.Verdict = c.ID, c.Step, c.Verdict
			action := cloneCase(tests[i].Case).Steps[c.Step-1]
			// Share input details for one step unless it is the only step in
			// the model-authored suite.
			if len(tests[i].Case.Steps) > 1 || slices.ContainsFunc(tests, func(t FrozenCase) bool {
				return !t.Control && t.Case.ID != c.ID
			}) {
				msg.Action = &action
			}
			msg.Source = feedbackStep(refs[i].First[c.Step-1], action.Table)
			msg.Target = feedbackStep(c.Target[c.Step-1], action.Table)
			if raw, _ := json.Marshal([]any{msg.Action, msg.Source, msg.Target}); len(raw) > 4096 {
				msg.Action = nil
				msg.Source.Tables, msg.Target.Tables = nil, nil
			}
			return msg
		}
		if attempt.Stage == StageStructure {
			return msg
		}
	}
	return nil
}

func feedbackStep(step StepObservation, table string) *StepObservation {
	index := slices.IndexFunc(step.Tables, func(s TableSnapshot) bool { return s.Table == table })
	if index >= 0 {
		step.Tables = step.Tables[index : index+1]
	}
	return cloneStep(step)
}

func catalogTableNames(catalog Catalog) []string {
	result := make([]string, 0, len(catalog.Tables))
	for _, table := range catalog.Tables {
		result = append(result, table.Name)
	}
	return result
}

func cloneStep(step StepObservation) *StepObservation {
	raw, _ := json.Marshal(step)
	var copied StepObservation
	_ = json.Unmarshal(raw, &copied)
	return &copied
}

func matched(v Verdict) bool { return v == MatchedAcceptance || v == MatchedRejection }

// improves enforces monotonic case-level improvement on the same suite.
// A new lost valid write or new unverified case always disqualifies a retry.
func improves(best, next Attempt) bool {
	if len(best.Cases) != len(next.Cases) {
		return false
	}
	moreMatches, fewerLost := false, false
	for i, prev := range best.Cases {
		new := next.Cases[i]
		if prev.ID != new.ID || prev.Digest != new.Digest || prev.Control != new.Control {
			return false
		}
		if matched(prev.Verdict) && !matched(new.Verdict) ||
			prev.Verdict != LostValidWrite && new.Verdict == LostValidWrite ||
			prev.Verdict != Unverified && new.Verdict == Unverified {
			return false
		}
		moreMatches = moreMatches || (!matched(prev.Verdict) && matched(new.Verdict))
		fewerLost = fewerLost || (prev.Verdict == LostValidWrite && new.Verdict != LostValidWrite)
	}
	return moreMatches || fewerLost
}

// selectedAttempt is the selected attempt, or nil when there is none.
func selectedAttempt(r Report) *Attempt {
	if r.Selected == nil || *r.Selected < 0 || *r.Selected >= len(r.Attempts) {
		return nil
	}
	return &r.Attempts[*r.Selected]
}

// attemptOutcome is the run's outcome: the suite's verdict, capped at
// incomplete while any hybrid gap is unverified by the gap gates.
func attemptOutcome(r Report) Outcome {
	outcome := suiteOutcome(r)
	if outcome == VerifiedForSuite && slices.ContainsFunc(r.Gaps, func(g GapReport) bool { return g.Status != "verified" }) {
		return Incomplete
	}
	return outcome
}

// suiteOutcome is the outcome the suite alone supports.
func suiteOutcome(r Report) Outcome {
	if r.Selected == nil {
		if slices.ContainsFunc(r.Attempts, func(a Attempt) bool { return a.Stage == StageStructure }) {
			return Differences
		}
		return Blocked
	}
	incomplete := len(r.CoverageGaps) > 0
	different := false
	for _, attempt := range []*Attempt{&r.Attempts[*r.Selected], r.Holdout} {
		if attempt == nil {
			continue
		}
		for _, c := range attempt.Cases {
			incomplete = incomplete || c.Verdict == Unverified
			different = different || (!matched(c.Verdict) && c.Verdict != Unverified)
		}
	}
	switch {
	case different:
		return Differences
	case incomplete:
		return Incomplete
	default:
		return VerifiedForSuite
	}
}

func rehearseSelection(ctx context.Context, b *Bundle, factory ScratchFactory) error {
	r := &b.Report
	reference, build, err := collectReference(ctx, factory, b.Catalog, b.SourceNames, b.Tests, b.Hybrid)
	b.ReplaySource, b.ReplayBuild = reference, build
	if err != nil {
		return err
	}
	if build != b.SourceBuild || jsonDigest(reference) != jsonDigest(b.Source) {
		return &RunError{StageReplay, "source_observations_changed"}
	}
	selected := r.Attempts[*r.Selected]
	program, err := candidateProgram(b, selected)
	if err != nil {
		return err
	}
	a, err := evaluateAttempt(ctx, factory, b.TargetNames, b.Catalog, b.Tests, reference, selected.Script, program)
	a.Counts = countCases(b.Tests, reference, a.Cases, len(r.Excluded))
	r.Replay = &a
	if err != nil {
		return err
	}
	if jsonDigest(a) != jsonDigest(selected) {
		return &RunError{StageReplay, "target_observations_changed"}
	}
	return nil
}

func rehearseHoldouts(ctx context.Context, b *Bundle, factory ScratchFactory, replay bool) error {
	if len(b.Holdouts) == 0 {
		return nil
	}
	source, build, err := collectReference(ctx, factory, b.Catalog, b.SourceNames, b.Holdouts, b.Hybrid)
	if err != nil {
		return err
	}
	if build != b.SourceBuild || replay && jsonDigest(source) != jsonDigest(b.HoldoutSource) {
		return &RunError{StageReplay, "holdout_source_observations_changed"}
	}
	selected := b.Report.Attempts[*b.Report.Selected]
	program, err := candidateProgram(b, selected)
	if err != nil {
		return err
	}
	attempt, err := evaluateAttempt(ctx, factory, b.TargetNames, b.Catalog, b.Holdouts, source, selected.Script, program)
	if err != nil {
		return err
	}
	attempt.Counts = countCases(b.Holdouts, source, attempt.Cases, 0)
	if attempt.Stage != StageBehavior || attempt.Build != selected.Build || replay && jsonDigest(attempt) != jsonDigest(b.Report.Holdout) {
		return &RunError{StageReplay, "holdout_target_observations_changed"}
	}
	b.HoldoutSource, b.Report.Holdout = source, &attempt
	return nil
}

// Replay revalidates the frozen suite and exact selected script and obtains
// fresh source and target observations. The caller supplies a trusted digest
// obtained separately from the bundle. Replay has no dependency on a model or
// a live catalog reader.
func Replay(ctx context.Context, runID string, saved Bundle, trustedDigest string, deps ReplayDependencies) (Result, error) {
	b := Bundle{Version: BundleVersion, Report: Report{RunID: runID, Outcome: Blocked}}
	if !runIDPattern.MatchString(runID) || runID == saved.Report.RunID || deps.Scratch == nil || deps.Artifacts == nil {
		return finish(ctx, nil, b, &RunError{StagePreflight, "invalid_replay_request"})
	}
	raw, _ := json.Marshal(saved)
	if !digestHex(trustedDigest) || !strings.EqualFold(sha(string(raw)), trustedDigest) || !supportedBundleVersion(saved.Version) {
		return finish(ctx, nil, b, &RunError{StageReplay, "bundle_digest_or_version_invalid"})
	}
	if saved.Renderer != nil && saved.Renderer.Version != ddl.RendererVersion {
		// A deterministic candidate is re-rendered on replay. A different
		// renderer could produce different bytes, so it is refused by name.
		return finish(ctx, nil, b, &RunError{StageReplay, "renderer_version_changed"})
	}
	if !validReplayBundle(saved) || !matchingPriorReplay(saved) {
		return finish(ctx, nil, b, &RunError{StageReplay, "bundle_evidence_invalid"})
	}

	if saved.ProtectionDigest != "" {
		protected, ok := deps.Scratch.(interface{ ProtectionDigest() string })
		if !ok || protected.ProtectionDigest() != saved.ProtectionDigest {
			return finish(ctx, nil, b, &RunError{StageReplay, "replay_protection_inventory_changed"})
		}
	}
	if saved.RequireAttestedReplay {
		if deps.Labs == nil || CheckLabPair(deps.Labs.Source, deps.Labs.Target, saved.Report.SourceEngine, saved.Report.TargetEngine) != nil {
			return finish(ctx, nil, b, &RunError{StageReplay, "scratch_replay_attestation_required"})
		}
		fresh := scratchLeaseDigests(deps.Labs.Source, deps.Labs.Target)
		for _, lease := range fresh {
			if slices.Contains(saved.ScratchLeaseDigests[:], lease) {
				return finish(ctx, nil, b, &RunError{StageReplay, "scratch_replay_requires_fresh_leases"})
			}
		}
	}

	if native, ok := deps.Scratch.(*NativeScratch); ok &&
		(saved.ProtectionDigest == "" || !saved.RequireAttestedReplay || deps.Labs == nil || !native.checkAttestedPair(*deps.Labs)) {
		return finish(ctx, nil, b, &RunError{StageReplay, "native_replay_requires_verified_run_attestation"})
	}

	// Detach all mutable data from the caller before invoking any dependency.
	_ = json.Unmarshal(raw, &b)
	b.Version = BundleVersion
	b.ParentDigest = strings.ToLower(trustedDigest)
	if b.RequireAttestedReplay {
		b.ScratchLeaseDigests = scratchLeaseDigests(deps.Labs.Source, deps.Labs.Target)
	}
	b.ReplaySource, b.ReplayBuild = nil, Build{}
	b.Report.RunID = runID
	b.Report.TestCalls, b.Report.DDLCalls, b.Report.ModelCalls = 0, 0, nil
	b.Report.Stop, b.Report.Replay = "replay", nil
	b.Report.Outcome = Blocked
	err := rehearseSelection(ctx, &b, deps.Scratch)
	if err == nil {
		err = rehearseHoldouts(ctx, &b, deps.Scratch, true)
	}
	if err == nil {
		b.Report.Outcome = attemptOutcome(b.Report)
	}
	return finish(ctx, deps.Artifacts, b, err)
}

func scratchLeaseDigests(source, target LabIdentity) [2]string {
	return [2]string{sha(source.Lease), sha(target.Lease)}
}

func validReplayBundle(b Bundle) bool {
	r := b.Report
	if !validCatalog(b.Catalog, r.SourceEngine) || !validScope(r.Required) || r.TargetEngine == "" ||
		r.Selected == nil || *r.Selected < 0 || *r.Selected >= len(r.Attempts) {
		return false
	}
	if !validSharedEvidence(b) || !validCandidateEvidence(r) {
		return false
	}
	// A renderer record exists exactly for deterministic candidates, only
	// in current bundles, and only with the constant render options.
	if (r.CandidateAuthor == DeterministicAuthor || b.Hybrid) != (b.Renderer != nil) ||
		b.Renderer != nil && (b.Version < previousBundleVersion ||
			*b.Renderer != currentRendererRecord(driver.Canonicalize(r.SourceEngine), driver.Canonicalize(r.TargetEngine))) {
		return false
	}
	if !validHybridEvidence(b) {
		return false
	}
	selected := r.Attempts[*r.Selected]
	if b.SourceBuild.Fidelity != FidelityPass || b.SourceBuild.CatalogKey == "" {
		return false
	}
	if r.Outcome != VerifiedForSuite && r.Outcome != Differences && r.Outcome != Incomplete {
		return false
	}
	if selected.Stage != StageBehavior || selected.Build.Fidelity != FidelityPass || selected.Build.CatalogKey == "" ||
		selected.ScriptSHA != sha(selected.Script) || !utf8.ValidString(selected.Script) || len(b.Source) != len(b.Tests) || len(selected.Cases) != len(b.Tests) {
		return false
	}
	var cases, controls []Case
	for _, test := range b.Tests {
		if test.Control {
			controls = append(controls, test.Case)
		} else {
			cases = append(cases, test.Case)
		}
	}
	frozen, _, err := freeze(cases, controls, b.Catalog, r.Required)
	if err != nil || !validSavedBindings(b) || !emailEvidence(b) ||
		compileFrozen(frozen, b.Catalog, b.SourceNames, b.TargetNames, r.Required) != nil ||
		!validHoldoutEvidence(b, frozen, selected) ||
		!slices.Equal(untested(r.Required), r.Untested) || !slices.Equal(catalogTableNames(b.Catalog), r.Tables) {
		return false
	}
	for i, test := range b.Tests {
		if !savedEvidenceFor(b.Catalog, b.TargetNames.Profile.sharedProjection(), test, b.Source[i], selected.Cases[i]) {
			return false
		}
	}
	return r.Counts == countCases(b.Tests, b.Source, selected.Cases, len(r.Excluded)) && selected.Counts == r.Counts &&
		slices.Equal(coverage(b.Catalog, r.Required, b.Tests, b.Source), r.CoverageGaps) &&
		(len(r.SourceCoverage) == 0 || jsonDigest(summarizeSourceCoverage(b.Catalog, b.Tests, b.Source)) == jsonDigest(r.SourceCoverage)) &&
		attemptOutcome(r) == r.Outcome
}

func validHoldoutEvidence(b Bundle, frozen []FrozenCase, selected Attempt) bool {
	r := b.Report
	if len(b.Holdouts) == 0 {
		return r.Holdout == nil && len(b.HoldoutSource) == 0 &&
			suiteDigest(b.Catalog, r.Required, frozen) == r.SuiteSHA && suiteDigest(b.Catalog, r.Required, b.Tests) == r.SuiteSHA
	}
	attempt := r.Holdout
	if attempt == nil || attempt.Script != selected.Script || attempt.ScriptSHA != selected.ScriptSHA ||
		attempt.Stage != StageBehavior || attempt.Build != selected.Build ||
		len(attempt.Cases) != len(b.Holdouts) || len(b.HoldoutSource) != len(b.Holdouts) {
		return false
	}
	cases := make([]Case, 0, len(b.Holdouts))
	for i, test := range b.Holdouts {
		if !savedEvidenceFor(b.Catalog, b.TargetNames.Profile.sharedProjection(), test, b.HoldoutSource[i], attempt.Cases[i]) {
			return false
		}
		cases = append(cases, test.Case)
	}
	holdouts, err := freezeHoldouts(cases, frozen, b.Catalog, r.Required)
	return err == nil && compileFrozen(holdouts, b.Catalog, b.SourceNames, b.TargetNames, r.Required) == nil &&
		suiteDigest(b.Catalog, r.Required, frozen, holdouts...) == r.SuiteSHA &&
		suiteDigest(b.Catalog, r.Required, b.Tests, b.Holdouts...) == r.SuiteSHA &&
		attempt.Counts == countCases(b.Holdouts, b.HoldoutSource, attempt.Cases, 0)
}

func validSavedBindings(b Bundle) bool {
	if b.SourceNames.Profile.Engine != b.Report.SourceEngine || b.TargetNames.Profile.Engine != b.Report.TargetEngine ||
		b.SourceNames.Profile.Namespace != "" || b.TargetNames.Profile.Namespace != "" {
		return false
	}
	source, sourceErr := FreezeNames(b.Catalog, b.SourceNames.Profile, nil)
	target, targetErr := FreezeNames(b.Catalog, b.TargetNames.Profile, b.TargetNames.Names)
	return sourceErr == nil && targetErr == nil && jsonDigest(source) == jsonDigest(b.SourceNames) &&
		jsonDigest(target) == jsonDigest(b.TargetNames)
}

func countCases(tests []FrozenCase, source []ReferenceResult, results []CaseResult, excluded int) CaseCounts {
	counts := CaseCounts{Excluded: excluded, Proposed: excluded}
	for i, test := range tests {
		if test.Control {
			continue
		}
		counts.Proposed++
		counts.Eligible++
		if i < len(source) && source[i].Issue == "" && len(source[i].First) > 0 {
			counts.VerifiedSource++
		}
		if i >= len(results) || results[i].Verdict == Unverified {
			counts.Unverified++
		} else {
			counts.Scored++
			if matched(results[i].Verdict) {
				counts.Matched++
			} else {
				counts.Different++
			}
		}
	}
	return counts
}

func validSavedEvidence(catalog Catalog, test FrozenCase, source ReferenceResult, target CaseResult) bool {
	return savedEvidenceFor(catalog, false, test, source, target)
}

func savedEvidenceFor(catalog Catalog, shared bool, test FrozenCase, source ReferenceResult, target CaseResult) bool {
	if test.Case.ID != source.ID || test.Case.ID != target.ID ||
		test.Digest != source.Digest || test.Digest != target.Digest || test.Control != target.Control ||
		!canonicalEvidencePrefix(catalog, test.Case, source.First) ||
		!canonicalEvidencePrefix(catalog, test.Case, source.Second) ||
		!canonicalEvidencePrefix(catalog, test.Case, target.Target) {
		return false
	}
	issue := referenceIssue(test.Case, source.First, source.Second, "", "")
	if source.Issue == "source_observation_incomplete" {
		// A missing/invalid step or a disagreeing fresh setup can leave only
		// a canonical prefix. Replay must reproduce the exact saved outcome.
		return target.Verdict == Unverified && target.Issue == source.Issue && target.Step == 0
	}
	if issue != source.Issue {
		return false
	}
	if issue != "" {
		return target.Verdict == Unverified && target.Issue == issue && target.Step == 0
	}
	if target.Verdict == Unverified && target.Step == 0 {
		return knownObservationIssue(target.Issue)
	}
	if len(target.Target) == 0 {
		return false
	}
	verdict, step := compareEvidence(catalog, shared, source.First, target.Target)
	issue = ""
	if verdict == Unverified {
		issue = "unclassified_observable_effect"
	}
	return target.Verdict == verdict && target.Step == step && target.Issue == issue
}

func canonicalEvidencePrefix(catalog Catalog, c Case, steps []StepObservation) bool {
	if len(steps) == 0 {
		return true
	}
	if len(steps) > len(c.Steps) {
		return false
	}
	c.Steps = c.Steps[:len(steps)]
	normalized, issue := normalizeObservation(catalog, c, steps)
	return issue == "" && jsonDigest(normalized) == jsonDigest(steps)
}

func knownObservationIssue(issue string) bool {
	switch issue {
	case "missing_or_extra_steps", "missing_step_or_affected_count", "write_effect_unconfirmed", "rejection_unconfirmed",
		"unknown_step_outcome", "table_observation_incomplete", "inserted_row_unconfirmed", "missing_final_step",
		"prefix_observations_disagree":
		return true
	default:
		return false
	}
}

func dependencyError(ctx context.Context, stage Stage, code string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return &RunError{stage, code}
}

func finish(ctx context.Context, artifacts ArtifactStore, b Bundle, err error) (Result, error) {
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		b.Report.Outcome = Blocked
		var runErr *RunError
		switch {
		case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
			b.Report.Outcome, b.Report.Stop = Cancelled, "context_cancelled"
		case errors.As(err, &runErr):
			b.Report.Stop = runErr.Code
		}
	}
	raw, _ := json.Marshal(b)
	if artifacts != nil {
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if artifacts.Save(saveCtx, b.Report.RunID, string(raw)) != nil {
			b.Report.Outcome, b.Report.Stop = Blocked, "artifact_save_failed"
			return Result{Bundle: b}, errors.Join(err, &RunError{StageArtifact, "artifact_save_failed"})
		}
	}
	return Result{Bundle: b, Digest: sha(string(raw))}, err
}
