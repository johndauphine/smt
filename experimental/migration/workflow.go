package migration

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	translatorInstructions = "Return a complete ordered target CREATE script for the source schema and an empty scratch namespace. On correction return a complete replacement."
	testAuthorInstructions = "Return JSON with cases containing id and steps. Steps use op, table, and values or where as appropriate. Use source identifiers, plain integers or decimals, null, or references to a column from exactly one previous inserted row. Use empty values for defaults. Explore normal and rejected writes across the required scope. Do not include SQL or expected answers."
)

func Plan(ctx context.Context, req Request, deps Dependencies) (Result, error) {
	req.Scope.Required = slices.Clone(req.Scope.Required)
	controls := make([]Case, 0, len(req.Controls))
	for _, control := range req.Controls {
		controls = append(controls, cloneCase(control))
	}
	if req.MaxOutputTokens == 0 {
		req.MaxOutputTokens = 8192
	}
	r := Report{MaxOutputTokens: req.MaxOutputTokens, RunID: req.RunID, SourceEngine: req.SourceEngine, TargetEngine: req.TargetEngine,
		Required: req.Scope.Required, Untested: untested(req.Scope.Required), Outcome: Blocked}
	b := Bundle{Version: BundleVersion, Report: r}
	if req.MaxAttempts == 0 {
		req.MaxAttempts = 3
	}
	if !runIDPattern.MatchString(req.RunID) || req.SourceEngine == "" || req.TargetEngine == "" ||
		!validScope(r.Required) || req.MaxOutputTokens < 1 || req.MaxOutputTokens > 131072 || req.MaxAttempts < 1 || req.MaxAttempts > 10 ||
		deps.Source == nil || deps.Scratch == nil || deps.TestAuthor == nil || deps.Translator == nil || deps.Artifacts == nil {
		return finish(ctx, nil, b, &RunError{StagePreflight, "invalid_request_or_dependencies"})
	}
	if req.Preflight != nil {
		if err := req.Preflight.Check(req.SourceEngine, req.TargetEngine, req.Draft); err != nil {
			return finish(ctx, nil, b, &RunError{StagePreflight, "route_or_scratch_preflight_failed"})
		}
	}
	err := runPlan(ctx, &b, deps, controls, req.MaxAttempts, req.Draft)
	return finish(ctx, deps.Artifacts, b, err)
}

func runPlan(ctx context.Context, b *Bundle, deps Dependencies, controls []Case, limit int, draft bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r := &b.Report
	catalog, err := deps.Source.ReadCatalog(ctx)
	if err != nil {
		return dependencyError(ctx, StagePreflight, "catalog_unavailable")
	}
	if !validCatalog(catalog, r.SourceEngine) {
		return &RunError{StagePreflight, "invalid_catalog"}
	}
	b.Catalog = cloneCatalog(catalog)
	r.Tables = catalogTableNames(b.Catalog)
	if err := ctx.Err(); err != nil {
		return err
	}

	// The test author runs first. The initial translator request is built from
	// the same catalog and its own instructions, independently of the reply.
	r.TestCalls++
	proposal, err := deps.TestAuthor.Generate(ctx, modelRequest(*b, TestAuthor, nil))
	if err != nil {
		return dependencyError(ctx, StageProvider, "test_author_failed")
	}
	cases, err := decodeProposal(proposal.Content)
	if err != nil {
		return &RunError{StageProposal, err.Error()}
	}
	b.Tests, r.Excluded, err = freeze(cases, controls, b.Catalog, r.Required)
	if err != nil {
		return &RunError{StageProposal, err.Error()}
	}
	r.SuiteSHA = suiteDigest(b.Catalog, r.Required, b.Tests)
	if draft {
		return planDraft(ctx, b, deps)
	}
	b.Source, b.SourceBuild, err = collectReference(ctx, deps.Scratch, b.Catalog, b.Tests)
	if err != nil {
		return err
	}
	r.CoverageGaps = coverage(b.Catalog, r.Required, b.Tests, b.Source)

	var feedback *Correction
	seen := make(map[string]bool)
	r.Stop = "budget_exhausted"
	for range limit {
		if err := ctx.Err(); err != nil {
			return err
		}
		r.DDLCalls++
		candidate, err := deps.Translator.Generate(ctx, modelRequest(*b, Translator, feedback))
		if err != nil {
			r.Attempts = append(r.Attempts, Attempt{Stage: StageProvider, Issue: "translator_failed"})
			return dependencyError(ctx, StageProvider, "translator_failed")
		}
		script := candidate.Content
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

		attempt, err := evaluateAttempt(ctx, deps.Scratch, r.TargetEngine, b.Catalog, b.Tests, b.Source, script)
		r.Attempts = append(r.Attempts, attempt)
		if err != nil {
			return err
		}
		if attempt.Build.Fidelity == FidelityPass && attempt.Stage == StageBehavior &&
			(r.Selected == nil || improves(r.Attempts[*r.Selected], attempt)) {
			i := len(r.Attempts) - 1
			r.Selected = &i
		}
		if attemptOutcome(*r) == VerifiedForSuite {
			r.Stop = "suite_matched"
			break
		}
		feedback = correction(attempt, b.Source, b.Tests)
		if feedback == nil {
			r.Stop = "no_correctable_evidence"
			break
		}
	}
	if r.Selected != nil {
		if err := rehearseSelection(ctx, b, deps.Scratch); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	latest, err := deps.Source.ReadCatalog(ctx)
	if err != nil {
		return dependencyError(ctx, StageReference, "catalog_recheck_failed")
	}
	if jsonDigest(latest) != jsonDigest(b.Catalog) {
		return &RunError{StageReference, "source_catalog_changed"}
	}
	r.Outcome = attemptOutcome(*r)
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
	candidate, err := deps.Translator.Generate(ctx, modelRequest(*b, Translator, nil))
	if err != nil {
		return dependencyError(ctx, StageProvider, "translator_failed")
	}
	script := candidate.Content
	if len(script) > maxScriptBytes || !utf8.ValidString(script) || strings.TrimSpace(script) == "" {
		return &RunError{StagePolicy, "script_size_or_encoding"}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	valid, err := deps.Scratch.Validate(ctx, cloneCatalog(b.Catalog), r.TargetEngine, script)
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

func modelRequest(b Bundle, role Role, feedback *Correction) ModelRequest {
	r := ModelRequest{ProtocolVersion: BundleVersion, MaxOutputTokens: b.Report.MaxOutputTokens, Role: role, SourceDescription: b.Catalog.Description,
		TargetEngine: b.Report.TargetEngine}
	if role == TestAuthor {
		r.Instructions = testAuthorInstructions
		r.RequiredActions = slices.Clone(b.Report.Required)
	} else {
		r.Instructions = translatorInstructions
		r.Correction = feedback
	}
	return r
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

func attemptOutcome(r Report) Outcome {
	if r.Selected == nil {
		return Blocked
	}
	incomplete := len(r.CoverageGaps) > 0
	different := false
	for _, c := range r.Attempts[*r.Selected].Cases {
		incomplete = incomplete || c.Verdict == Unverified
		different = different || (!matched(c.Verdict) && c.Verdict != Unverified)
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
	reference, build, err := collectReference(ctx, factory, b.Catalog, b.Tests)
	b.ReplaySource, b.ReplayBuild = reference, build
	if err != nil {
		return err
	}
	if build != b.SourceBuild || jsonDigest(reference) != jsonDigest(b.Source) {
		return &RunError{StageReplay, "source_observations_changed"}
	}
	selected := r.Attempts[*r.Selected]
	a, err := evaluateAttempt(ctx, factory, r.TargetEngine, b.Catalog, b.Tests, reference, selected.Script)
	r.Replay = &a
	if err != nil {
		return err
	}
	if jsonDigest(a) != jsonDigest(selected) {
		return &RunError{StageReplay, "target_observations_changed"}
	}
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
	if sha(string(raw)) != trustedDigest || saved.Version != BundleVersion {
		return finish(ctx, nil, b, &RunError{StageReplay, "bundle_digest_or_version_invalid"})
	}
	if !validReplayBundle(saved) {
		return finish(ctx, nil, b, &RunError{StageReplay, "bundle_evidence_invalid"})
	}

	// Detach all mutable data from the caller before invoking any dependency.
	_ = json.Unmarshal(raw, &b)
	b.ParentDigest = trustedDigest
	b.ReplaySource, b.ReplayBuild = nil, Build{}
	b.Report.RunID = runID
	b.Report.TestCalls, b.Report.DDLCalls = 0, 0
	b.Report.Stop, b.Report.Replay = "replay", nil
	b.Report.Outcome = Blocked
	err := rehearseSelection(ctx, &b, deps.Scratch)
	if err == nil {
		b.Report.Outcome = attemptOutcome(b.Report)
	}
	return finish(ctx, deps.Artifacts, b, err)
}

func validReplayBundle(b Bundle) bool {
	r := b.Report
	if !validCatalog(b.Catalog, r.SourceEngine) || !validScope(r.Required) || r.TargetEngine == "" ||
		r.Selected == nil || *r.Selected < 0 || *r.Selected >= len(r.Attempts) {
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
	if err != nil || suiteDigest(b.Catalog, r.Required, frozen) != r.SuiteSHA ||
		suiteDigest(b.Catalog, r.Required, b.Tests) != r.SuiteSHA ||
		!slices.Equal(untested(r.Required), r.Untested) || !slices.Equal(catalogTableNames(b.Catalog), r.Tables) {
		return false
	}
	for i, test := range b.Tests {
		if !validSavedEvidence(b.Catalog, test, b.Source[i], selected.Cases[i]) {
			return false
		}
	}
	return slices.Equal(coverage(b.Catalog, r.Required, b.Tests, b.Source), r.CoverageGaps) &&
		attemptOutcome(r) == r.Outcome
}

func validSavedEvidence(catalog Catalog, test FrozenCase, source ReferenceResult, target CaseResult) bool {
	if test.Case.ID != source.ID || test.Case.ID != target.ID ||
		test.Digest != source.Digest || test.Digest != target.Digest || test.Control != target.Control {
		return false
	}
	first, firstIssue := normalizeObservation(catalog, test.Case, source.First)
	second, secondIssue := normalizeObservation(catalog, test.Case, source.Second)
	dst, targetIssue := normalizeObservation(catalog, test.Case, target.Target)
	if firstIssue != "" || secondIssue != "" || targetIssue != "" {
		return false
	}
	if jsonDigest(first) != jsonDigest(source.First) || jsonDigest(second) != jsonDigest(source.Second) ||
		jsonDigest(dst) != jsonDigest(target.Target) {
		return false
	}
	issue := referenceIssue(test.Case, first, second, "", "")
	if issue != source.Issue {
		return false
	}
	if issue != "" {
		return target.Verdict == Unverified && target.Issue == issue && target.Step == 0
	}
	verdict, step := compareCase(first, dst)
	return target.Verdict == verdict && target.Step == step && target.Issue == ""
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
