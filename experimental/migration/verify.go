package migration

// verify.go owns Verify: the behavioural harness run on a candidate that a
// trusted author already wrote, with no translator role. It shares Plan's
// pipeline (catalog, name freezing, test authoring, reference capture,
// rehearsal, holdouts and evidence) and must never call a translator, retry
// the candidate, or execute bytes that have not passed the scratch factory's
// whole-script validation.

import (
	"context"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/johndauphine/smt/internal/logging"
)

// candidateAuthorPattern bounds the author label recorded in the report. It
// is a short identifier such as "deterministic", never free text.
var candidateAuthorPattern = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,63}$`)

// VerifyRequest asks Verify to rehearse one complete target candidate.
//
// Request carries the same settings as for Plan. Draft is refused, because a
// draft has no rehearsal, and MaxAttempts must be zero or one, because the
// candidate is rehearsed exactly once and never corrected.
type VerifyRequest struct {
	Request
	// Candidate is the complete target script. It still passes the scratch
	// factory's whole-script validation before any byte executes.
	Candidate string
	// CandidateAuthor names who wrote Candidate, such as "deterministic".
	// It is recorded in the report and must match [a-z][a-z0-9_.-]{0,63}.
	CandidateAuthor string
}

// VerifyDependencies are Plan's dependencies without a translator. The test
// author still writes and freezes the suite before the candidate is built.
type VerifyDependencies struct {
	TestAuthor Model
	Source     CatalogReader
	Scratch    ScratchFactory
	Artifacts  ArtifactStore
}

// trustedCandidate is a candidate supplied to Verify instead of the
// translator. "Trusted" describes its author only: the bytes are validated
// exactly like a translator's.
type trustedCandidate struct {
	script, author string
}

// Verify rehearses a candidate written by a trusted author against the
// source, with the same frozen suite, reference capture, structural and
// behavioural gates, holdouts and evidence as Plan. It makes no translator
// call, so the report's DDLCalls is zero, and the outcome reflects this one
// candidate: there is no correction loop. A verified result can be replayed
// with Replay like any other.
//
// Use it to check the deterministic renderer against the source, or any
// other candidate whose author is not a model.
func Verify(ctx context.Context, req VerifyRequest, deps VerifyDependencies) (Result, error) {
	logging.Debug("verify start: run=%s source=%s target=%s author=%q candidate_sha=%s",
		req.RunID, req.SourceEngine, req.TargetEngine, req.CandidateAuthor, sha(req.Candidate))
	result, err := plan(ctx, req.Request, Dependencies{
		TestAuthor: deps.TestAuthor, Source: deps.Source, Scratch: deps.Scratch, Artifacts: deps.Artifacts,
	}, &trustedCandidate{script: req.Candidate, author: req.CandidateAuthor})
	logging.Debug("verify finish: run=%s outcome=%s stop=%s digest=%s",
		req.RunID, result.Bundle.Report.Outcome, result.Bundle.Report.Stop, result.Digest)
	return result, err
}

// validCandidate checks the parts of a Verify request that Plan's own
// preflight does not cover.
func validCandidate(c trustedCandidate, req Request) bool {
	return strings.TrimSpace(c.script) != "" && candidateAuthorPattern.MatchString(c.author) &&
		!req.Draft && (req.MaxAttempts == 0 || req.MaxAttempts == 1)
}

// checkVerify is Preflight.Check for a run without a translator: the test
// author route and the scratch labs are checked as usual. plan refuses a
// configured translator route before calling it.
func (p Preflight) checkVerify(source, target string, draft bool) error {
	if err := p.Disclosure.Check(p.TestAuthor); err != nil {
		return err
	}
	if draft {
		return nil
	}
	return CheckLabPair(p.SourceScratch, p.TargetScratch, source, target)
}

// validCandidateEvidence checks a saved report's Verify fields before replay.
// A Plan report has no author. A Verify report has a bounded author label,
// exactly one attempt and no translator call of any kind.
func validCandidateEvidence(r Report) bool {
	if r.CandidateAuthor == "" {
		return true
	}
	if !candidateAuthorPattern.MatchString(r.CandidateAuthor) || len(r.Attempts) != 1 || r.DDLCalls != 0 {
		return false
	}
	for _, call := range r.ModelCalls {
		if call.Role == Translator {
			return false
		}
	}
	return true
}

// verifyCandidate rehearses the single candidate. It mirrors one iteration
// of translationSteps.run without the provider call or any feedback, and it
// leaves r.DDLCalls untouched. It has no repeated-script check because there
// is only one script.
func verifyCandidate(ctx context.Context, r *Report, script string, evaluate func(string) (Attempt, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(script) > maxScriptBytes || !utf8.ValidString(script) {
		r.Attempts = append(r.Attempts, Attempt{ScriptSHA: sha(script), Stage: StagePolicy, Issue: "script_size_or_encoding"})
		r.Stop = "script_size_or_encoding"
		return nil
	}
	attempt, err := evaluate(script)
	r.Attempts = append(r.Attempts, attempt)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.Stop = "candidate_not_verified"
	if selectAttempt(r, attempt) {
		r.Stop = "suite_matched"
	}
	logging.Debug("verify candidate: run=%s stage=%s issue=%s fidelity=%s stop=%s",
		r.RunID, attempt.Stage, attempt.Issue, attempt.Build.Fidelity, r.Stop)
	return nil
}
