package migration_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	m "github.com/johndauphine/smt/experimental/migration"
)

// verifyFixture adapts the scripted route fixture to Verify. The translator it
// returns has no replies, so any call to it would be visible in its calls.
func verifyFixture(t *testing.T, candidate string) (m.VerifyRequest, m.VerifyDependencies, *scratch, *scriptedModel, *scriptedModel) {
	t.Helper()
	req, deps, factory, translator, tester := routeFixture(t)
	return m.VerifyRequest{Request: req, Candidate: candidate, CandidateAuthor: "deterministic"},
		m.VerifyDependencies{TestAuthor: deps.TestAuthor, Source: deps.Source, Scratch: deps.Scratch, Artifacts: deps.Artifacts},
		factory, translator, tester
}

// TestVerifyMatchesTrustedCandidateWithoutTranslator runs the whole harness on
// a correct candidate: one test-author call, zero translator calls, one
// attempt, a fresh replay inside the run, and an offline Replay afterwards.
func TestVerifyMatchesTrustedCandidateWithoutTranslator(t *testing.T) {
	req, deps, factory, translator, tester := verifyFixture(t, correctedScript)
	result, err := m.Verify(t.Context(), req, deps)
	report := result.Bundle.Report
	if err != nil || report.Outcome != m.VerifiedForSuite || report.Stop != "suite_matched" {
		t.Fatalf("outcome %s, stop %s, error %v", report.Outcome, report.Stop, err)
	}
	if len(translator.calls) != 0 || len(tester.calls) != 1 || report.DDLCalls != 0 || report.TestCalls != 1 {
		t.Fatalf("role calls: translator %d, tester %d, report %d/%d", len(translator.calls), len(tester.calls), report.DDLCalls, report.TestCalls)
	}
	if report.CandidateAuthor != "deterministic" || len(report.Attempts) != 1 || report.Selected == nil || *report.Selected != 0 {
		t.Fatalf("author %q, attempts %d, selected %v", report.CandidateAuthor, len(report.Attempts), report.Selected)
	}
	if selected := report.Attempts[0]; selected.Script != correctedScript || !reflect.DeepEqual(report.Replay, &selected) {
		t.Fatal("the exact candidate was not selected and replayed")
	}
	assertFrozen(t, result.Bundle, factory)

	raw, ok := deps.Artifacts.(*m.MemoryArtifacts).Get(req.RunID)
	var saved m.Bundle
	if !ok || json.Unmarshal([]byte(raw), &saved) != nil || saved.Report.CandidateAuthor != "deterministic" {
		t.Fatal("artifact cannot be loaded or lost the candidate author")
	}
	replayed, err := m.Replay(t.Context(), "verify_replay", saved, result.Digest, m.ReplayDependencies{Scratch: factory, Artifacts: deps.Artifacts})
	if err != nil || replayed.Bundle.Report.Outcome != m.VerifiedForSuite || len(translator.calls) != 0 || len(tester.calls) != 1 {
		t.Fatalf("offline replay: %s, %v", replayed.Bundle.Report.Outcome, err)
	}
}

// TestVerifyCatchesSeededDefects is phase 1's seeded-defect gate: a wrong
// identity seed and a wrong identity generation mode must each fail, in one
// attempt, without asking anyone for a correction.
func TestVerifyCatchesSeededDefects(t *testing.T) {
	for _, tt := range []struct {
		name, candidate string
	}{
		// START WITH 1 instead of the source's 41: generated keys differ.
		{"wrong identity seed", regressingScript},
		// BY DEFAULT instead of ALWAYS: explicit identity inserts are accepted.
		{"wrong identity mode", firstScript},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req, deps, factory, translator, _ := verifyFixture(t, tt.candidate)
			result, err := m.Verify(t.Context(), req, deps)
			report := result.Bundle.Report
			if err != nil || report.Outcome == m.VerifiedForSuite || report.Stop != "candidate_not_verified" {
				t.Fatalf("defect not caught: outcome %s, stop %s, error %v", report.Outcome, report.Stop, err)
			}
			if len(report.Attempts) != 1 || report.DDLCalls != 0 || len(translator.calls) != 0 {
				t.Fatalf("attempts %d, translator calls %d/%d", len(report.Attempts), report.DDLCalls, len(translator.calls))
			}
			assertFrozen(t, result.Bundle, factory)
		})
	}
}

// TestVerifyRefusedCandidateNeverOpensTarget keeps the whole-script grammar in
// force: a candidate the scratch factory refuses never reaches a target.
func TestVerifyRefusedCandidateNeverOpensTarget(t *testing.T) {
	req, deps, factory, _, _ := verifyFixture(t, "CREATE TABLE unrelated (id integer);")
	result, err := m.Verify(t.Context(), req, deps)
	report := result.Bundle.Report
	if err != nil || report.Outcome == m.VerifiedForSuite || len(report.Attempts) != 1 || report.Attempts[0].Stage != m.StagePolicy ||
		report.Attempts[0].Issue != "script_refused" || report.Stop != "candidate_not_verified" {
		t.Fatalf("refused candidate: outcome %s, attempts %+v, error %v", report.Outcome, report.Attempts, err)
	}
	for _, opened := range factory.opened {
		if opened.Side == m.TargetSide {
			t.Fatal("a refused candidate opened target scratch")
		}
	}
}

// TestVerifyRefusesInvalidRequests covers the Verify-specific preflight. Each
// case fails before the catalog is read or any model is called.
func TestVerifyRefusesInvalidRequests(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*m.VerifyRequest)
		code   string
	}{
		{"empty candidate", func(r *m.VerifyRequest) { r.Candidate = "  \n" }, "invalid_verification_candidate"},
		{"free-text author", func(r *m.VerifyRequest) { r.CandidateAuthor = "Deterministic renderer" }, "invalid_verification_candidate"},
		{"missing author", func(r *m.VerifyRequest) { r.CandidateAuthor = "" }, "invalid_verification_candidate"},
		{"draft", func(r *m.VerifyRequest) { r.Draft = true }, "invalid_verification_candidate"},
		{"retry budget", func(r *m.VerifyRequest) { r.MaxAttempts = 3 }, "invalid_verification_candidate"},
		{"translator route", func(r *m.VerifyRequest) {
			r.Preflight = &m.Preflight{Translator: m.ProviderRoute{Model: "fixture", Endpoint: "https://provider.invalid/v1"}}
		}, "verify_forbids_translator_route"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req, deps, factory, translator, tester := verifyFixture(t, correctedScript)
			tt.change(&req)
			result, err := m.Verify(t.Context(), req, deps)
			report := result.Bundle.Report
			if err == nil || report.Outcome != m.Blocked || report.Stop != tt.code {
				t.Fatalf("want %s, got outcome %s, stop %s, error %v", tt.code, report.Outcome, report.Stop, err)
			}
			if len(tester.calls) != 0 || len(translator.calls) != 0 || len(factory.opened) != 0 ||
				deps.Source.(*catalogReader).reads != 0 {
				t.Fatal("an invalid request reached a model, scratch or the catalog")
			}
		})
	}
}

// TestPlanStillRequiresTranslator pins that sharing the pipeline with Verify
// did not make the translator optional for Plan.
func TestPlanStillRequiresTranslator(t *testing.T) {
	req, deps, _, _, _ := routeFixture(t, correctedScript)
	deps.Translator = nil
	result, err := m.Plan(t.Context(), req, deps)
	if err == nil || result.Bundle.Report.Stop != "invalid_request_or_dependencies" {
		t.Fatalf("Plan without a translator: stop %s, error %v", result.Bundle.Report.Stop, err)
	}
}

// TestVerifyRunsHoldoutsAndCatalogRecheck keeps the post-selection stages in a
// Verify run: holdouts are rehearsed after selection, and a live catalog that
// drifted during the run blocks the result.
func TestVerifyRunsHoldoutsAndCatalogRecheck(t *testing.T) {
	insertRoute := m.Action{Op: m.Insert, Table: "Route", Values: map[string]m.Value{}}
	req, deps, _, _, _ := verifyFixture(t, correctedScript)
	req.Holdouts = []m.Case{{ID: "holdout_route", Steps: []m.Action{insertRoute}}}
	result, err := m.Verify(t.Context(), req, deps)
	report := result.Bundle.Report
	if err != nil || report.Outcome != m.VerifiedForSuite || report.Holdout == nil || report.Holdout.Counts.Matched != 1 {
		t.Fatalf("holdout not rehearsed: outcome %s, holdout %+v, error %v", report.Outcome, report.Holdout, err)
	}
	if reads := deps.Source.(*catalogReader).reads; reads != 2 {
		t.Fatalf("catalog reads = %d, want the initial read and the recheck", reads)
	}
	// assertFrozen is not used here: it knows only the main suite, and the
	// holdout case is frozen separately.

	req, deps, _, _, _ = verifyFixture(t, correctedScript)
	deps.Source.(*catalogReader).drift = true
	result, err = m.Verify(t.Context(), req, deps)
	if err == nil || result.Bundle.Report.Stop != "source_catalog_changed" {
		t.Fatalf("drifted catalog: stop %s, error %v", result.Bundle.Report.Stop, err)
	}
}

// TestVerifyRecordsSizeOrEncodingRefusal pins the pre-validation check on the
// candidate's bytes: invalid UTF-8 is recorded as one policy attempt and
// never reaches the scratch factory.
func TestVerifyRecordsSizeOrEncodingRefusal(t *testing.T) {
	req, deps, factory, _, _ := verifyFixture(t, "CREATE TABLE \xff (id integer);")
	result, err := m.Verify(t.Context(), req, deps)
	report := result.Bundle.Report
	if err != nil || report.Stop != "script_size_or_encoding" || len(report.Attempts) != 1 ||
		report.Attempts[0].Stage != m.StagePolicy || report.Attempts[0].Script != "" {
		t.Fatalf("stop %s, attempts %+v, error %v", report.Stop, report.Attempts, err)
	}
	if len(factory.validations) != 0 {
		t.Fatal("invalid bytes reached the scratch factory")
	}
}

// verifyLab builds an attested scratch identity for preflight tests.
func verifyLab(engine, server, lease string) m.LabIdentity {
	return m.LabIdentity{Engine: engine, Server: server, Database: "lab", Namespace: "scratch", Principal: "runner-" + lease,
		Lease: lease, AdministratorDesignated: true, ProtectedResourcesExcluded: true, PrivilegesVerified: true,
		NamespaceVerified: true, CleanupReady: true}
}

// TestVerifyPreflightChecksTestAuthorAndLabs runs a configured preflight with
// no translator route: attested labs pass and require attested replay, while
// a missing lab pair is refused before any model or scratch use.
func TestVerifyPreflightChecksTestAuthorAndLabs(t *testing.T) {
	author := m.ProviderRoute{Model: "fixture", Endpoint: "http://127.0.0.1:1234/v1"}
	req, deps, _, _, _ := verifyFixture(t, correctedScript)
	req.Preflight = &m.Preflight{TestAuthor: author,
		SourceScratch: verifyLab("mssql", "source.invalid", "lease-source"), TargetScratch: verifyLab("postgres", "target.invalid", "lease-target")}
	result, err := m.Verify(t.Context(), req, deps)
	if err != nil || result.Bundle.Report.Outcome != m.VerifiedForSuite || !result.Bundle.RequireAttestedReplay {
		t.Fatalf("attested preflight: outcome %s, attested replay %t, error %v",
			result.Bundle.Report.Outcome, result.Bundle.RequireAttestedReplay, err)
	}

	req, deps, factory, _, tester := verifyFixture(t, correctedScript)
	req.Preflight = &m.Preflight{TestAuthor: author}
	result, err = m.Verify(t.Context(), req, deps)
	if err == nil || result.Bundle.Report.Stop != "route_or_scratch_preflight_failed" || len(tester.calls) != 0 || len(factory.opened) != 0 {
		t.Fatalf("missing labs: stop %s, error %v", result.Bundle.Report.Stop, err)
	}
}

// TestPlanBundleHasNoCandidateAuthor keeps Plan's saved bytes unchanged: the
// omitempty author field never appears in a model-authored bundle.
func TestPlanBundleHasNoCandidateAuthor(t *testing.T) {
	req, deps, _, _, _ := routeFixture(t, correctedScript)
	if _, err := m.Plan(t.Context(), req, deps); err != nil {
		t.Fatal(err)
	}
	raw, ok := deps.Artifacts.(*m.MemoryArtifacts).Get(req.RunID)
	if !ok || strings.Contains(raw, "CandidateAuthor") {
		t.Fatal("a Plan bundle carries a candidate author field")
	}
}
