//go:build smt_scratch_integration

package migration

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// This opt-in gate is independent of the recorded qualification scenarios.
// Use only the explicit test credential and a new private evidence directory.
func TestOpenAIScratchAcceptance(t *testing.T) {
	runOpenAIQualification(t, os.Getenv("SMT_AI_OPENAI_ACCEPTANCE_DIR"), false)
}

func TestOpenAIMixedScratchAcceptance(t *testing.T) {
	dir := os.Getenv("SMT_AI_MIXED_ACCEPTANCE_DIR")
	if dir == "" {
		t.Skip("requires a separate explicit mixed acceptance directory")
	}
	runOpenAIQualification(t, dir, true)
}

func runOpenAIQualification(t *testing.T, dir string, mixed bool) {
	t.Helper()
	model := os.Getenv("SMT_AI_OPENAI_ACCEPTANCE_MODEL")
	if model == "" {
		t.Skip("live OpenAI acceptance requires explicit model selection")
	}
	if os.Getenv("SMT_AI_OPENAI_ACCEPTANCE_KEY") == "" || os.Getenv("SMT_AI_SCRATCH_ACCEPTANCE_MANIFEST") == "" {
		t.Fatal("explicit live credential and synthetic lab manifest required")
	}
	if !filepath.IsAbs(dir) {
		t.Fatal("provide a fresh absolute evidence directory")
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	files, err := NewFileArtifacts(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	const origin = "https://api.openai.com"
	run := &liveAcceptance{dir: dir, artifacts: files,
		route:   ProviderRoute{Kind: OpenAIResponses, Model: model, Endpoint: origin},
		consent: Disclosure{AllowedOrigins: []string{origin}, AllowedEndpoints: []string{origin + "/v1/responses"}},
	}
	t.Logf("Synthetic matrix mixed=%t, both roles use %q at %s/v1/responses with low reasoning", mixed, model, origin)
	runScratchMatrix(t, run, mixed)
}

type liveAcceptance struct {
	dir       string
	artifacts *FileArtifacts
	route     ProviderRoute
	consent   Disclosure
}

func confirmedOpenAIModel(requested, reported string) bool {
	if requested == reported {
		return true
	}
	// A floating ID can resolve to a dated snapshot. Never accept a
	// different model just because its ID starts with the requested ID.
	suffix, ok := strings.CutPrefix(reported, requested+"-")
	_, err := time.Parse(time.DateOnly, suffix)
	return ok && err == nil
}

func TestConfirmedOpenAIModel(t *testing.T) {
	for reported, want := range map[string]bool{
		"fixture": true, "fixture-2026-01-01": true, "fixture-mini": false,
		"fixture-2026-02-31": false, "other": false, "": false,
	} {
		if confirmedOpenAIModel("fixture", reported) != want {
			t.Errorf("unexpected provider identity decision for %q", reported)
		}
	}
}

func (a *liveAcceptance) run(t *testing.T, req Request, opts NativeScratchOptions, source CatalogReader, factory *NativeScratch, pair ScratchPair) []CaseResult {
	t.Helper()
	client := func() *HTTPModel {
		m, err := NewHTTPModel(HTTPModelOptions{Kind: OpenAIResponses, Route: a.route, Consent: a.consent,
			Key: os.Getenv("SMT_AI_OPENAI_ACCEPTANCE_KEY"), Reasoning: "low", Timeout: 3 * time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(m.CloseIdleConnections)
		return m
	}
	req.MaxTestRepairs = 2
	req.Preflight = &Preflight{Translator: a.route, TestAuthor: a.route, Disclosure: a.consent, SourceScratch: pair.Source, TargetScratch: pair.Target}
	t.Logf("Attested %s %s to %s %s, restricted writers confirmed", req.SourceEngine, pair.Source.Version, req.TargetEngine, pair.Target.Version)
	result, err := Plan(t.Context(), req, Dependencies{Source: source, Scratch: factory, Translator: client(), TestAuthor: client(), Artifacts: a.artifacts})
	r := result.Bundle.Report
	t.Logf("Plan %s outcome=%s stop=%s cases=%+v tests=%d ddl=%d digest=%s", req.RunID, r.Outcome, r.Stop, r.Counts, r.TestCalls, r.DDLCalls, result.Digest)
	for _, call := range r.ModelCalls {
		t.Logf("role=%s requested=%q reported=%q finish=%s failure=%s usage=%+v", call.Role, call.Model, call.ReportedModel, call.Finish, call.Failure, call.Usage)
	}
	for i, attempt := range r.Attempts {
		t.Logf("Attempt %d stage=%s issue=%s fidelity=%s", i+1, attempt.Stage, attempt.Issue, attempt.Build.Fidelity)
	}
	if err != nil {
		t.Fatal(err)
	}
	// A connected repair (decision 7) adds one author call.
	authorCalls := req.MaxTestRepairs + 1 + len(r.DiscardedSuites)
	if r.TestCalls < 1 || r.TestCalls > authorCalls || r.DDLCalls < 1 || r.DDLCalls > req.MaxAttempts || len(r.ModelCalls) != r.TestCalls+r.DDLCalls {
		t.Fatal("unexpected live call counts")
	}
	for i, call := range r.ModelCalls {
		role := Translator
		if i < r.TestCalls {
			role = TestAuthor
		}
		if call.Role != role || call.Model != a.route.Model || call.Failure != "" || call.Finish != "completed" ||
			!confirmedOpenAIModel(a.route.Model, call.ReportedModel) {
			t.Fatal("live provider did not confirm the requested model and role")
		}
	}
	check := func(result Result) Bundle {
		t.Helper()
		saved, err := LoadEvidence(filepath.Join(a.dir, "runs", result.Bundle.Report.RunID, "ai"), EvidenceTrust{Digest: result.Digest})
		if err != nil || !saved.Authenticated || saved.Digest != result.Digest {
			t.Fatalf("failed to authenticate evidence: %v", err)
		}
		return saved.Bundle
	}
	saved := check(result)
	if r.Selected == nil || r.Replay == nil {
		t.Fatalf("no selectable candidate: %s", r.Outcome)
	}
	fresh, labs := acceptanceFactory(t, opts)
	replayed, err := Replay(t.Context(), req.RunID+"_replay", saved, result.Digest, ReplayDependencies{Scratch: fresh, Labs: &labs, Artifacts: a.artifacts})
	rr := replayed.Bundle.Report
	t.Logf("Replay %s outcome=%s digest=%s", rr.RunID, rr.Outcome, replayed.Digest)
	if err != nil {
		t.Fatal(err)
	}
	check(replayed)
	if rr.TestCalls != 0 || rr.DDLCalls != 0 || len(rr.ModelCalls) != 0 || rr.Outcome != r.Outcome || rr.Replay == nil || !reflect.DeepEqual(r.Replay.Cases, rr.Replay.Cases) || replayed.Bundle.ParentDigest != result.Digest {
		t.Fatal("fresh model-free replay disagreed")
	}
	if r.Outcome != VerifiedForSuite || len(r.CoverageGaps) != 0 || len(r.Untested) != 0 || r.Counts.Matched < 1 || r.Counts.Matched != r.Counts.Eligible {
		t.Fatalf("suite did not verify: %s gaps %v", r.Outcome, r.CoverageGaps)
	}
	if _, err := VerifiedSQL(replayed.Bundle); err != nil {
		t.Fatal(err)
	}
	return rr.Replay.Cases
}
