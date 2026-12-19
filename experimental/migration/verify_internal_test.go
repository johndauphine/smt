package migration

import (
	"strings"
	"testing"
)

// TestEvidenceMarkdownNamesCandidateAuthor pins the Verify line in report.md.
// LoadEvidence regenerates this text and compares its hash, so the line must
// exist from the first Verify bundle onward. Plan reports must not gain it.
func TestEvidenceMarkdownNamesCandidateAuthor(t *testing.T) {
	b := Bundle{Version: BundleVersion, Report: Report{RunID: "verify", SourceEngine: "mssql", TargetEngine: "postgres",
		Outcome: VerifiedForSuite, CandidateAuthor: "deterministic"}}
	if got := string(evidenceMarkdown(b)); !strings.Contains(got, "    Candidate written by deterministic; no translator calls.\n") {
		t.Fatalf("Verify evidence lacks the author line:\n%s", got)
	}
	b.Report.CandidateAuthor = ""
	if got := string(evidenceMarkdown(b)); strings.Contains(got, "Candidate written by") {
		t.Fatalf("Plan evidence gained an author line:\n%s", got)
	}
}

// TestValidCandidateEvidence covers the replay-time consistency check for
// the Verify fields of a saved report.
func TestValidCandidateEvidence(t *testing.T) {
	one := []Attempt{{}}
	for _, tt := range []struct {
		name string
		r    Report
		want bool
	}{
		{"plan report", Report{Attempts: []Attempt{{}, {}}, DDLCalls: 2, ModelCalls: []ModelCall{{Role: Translator}}}, true},
		{"verify report", Report{CandidateAuthor: "deterministic", Attempts: one, ModelCalls: []ModelCall{{Role: TestAuthor}}}, true},
		{"free-text author", Report{CandidateAuthor: "Deterministic renderer", Attempts: one}, false},
		{"several attempts", Report{CandidateAuthor: "deterministic", Attempts: []Attempt{{}, {}}}, false},
		{"translator count", Report{CandidateAuthor: "deterministic", Attempts: one, DDLCalls: 1}, false},
		{"translator call", Report{CandidateAuthor: "deterministic", Attempts: one, ModelCalls: []ModelCall{{Role: Translator}}}, false},
	} {
		if got := validCandidateEvidence(tt.r); got != tt.want {
			t.Errorf("%s: got %t, want %t", tt.name, got, tt.want)
		}
	}
}
