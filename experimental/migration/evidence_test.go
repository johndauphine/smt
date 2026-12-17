package migration

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEvidenceSignatureTamperAndPrivateFiles(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "evidence")
	store, err := NewFileArtifacts(root, private)
	if err != nil {
		t.Fatal(err)
	}
	b := Bundle{Version: BundleVersion, DraftScript: "CREATE TABLE fixture (id INT);",
		Report: Report{RunID: "draft", Outcome: DraftOnly, SourceEngine: "mssql", TargetEngine: "postgres"}}
	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(t.Context(), "draft", string(raw)); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "runs", "draft", "ai")
	files := []string{"bundle.json", "report.json", "report.md", "manifest.json", "manifest.ed25519", "draft.sql"}
	for _, name := range files {
		st, err := os.Stat(filepath.Join(dir, name))
		if err != nil || st.Mode().Perm() != 0600 {
			t.Fatalf("evidence file is not private: %s %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "selected.sql")); !os.IsNotExist(err) {
		t.Fatal("draft published a selected script")
	}
	loaded, err := LoadEvidence(dir, EvidenceTrust{PublicKey: public})
	if err != nil || !loaded.Authenticated || loaded.Digest != sha(string(raw)) {
		t.Fatalf("signed bundle did not authenticate: %+v, %v", loaded, err)
	}
	if err := store.Save(t.Context(), "draft", string(raw)); err == nil {
		t.Fatal("run ID was overwritten")
	}
	if _, err := LoadEvidence(dir, EvidenceTrust{Digest: sha("fake external digest")}); err == nil {
		t.Fatal("external wrong digest accepted")
	}
	if err := os.WriteFile(filepath.Join(dir, "draft.sql"), []byte("edited script"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadEvidence(dir, EvidenceTrust{PublicKey: public}); err == nil {
		t.Fatal("changed SQL accepted")
	}
}

func TestTrustedBundleRejectsInconsistentArtifactManifest(t *testing.T) {
	for _, test := range []struct {
		name, artifact, replacement string
		remove                      bool
	}{
		{name: "rewritten JSON", artifact: "report.json", replacement: `{"RunID":"draft","Outcome":"verified_for_suite"}`},
		{name: "rewritten Markdown", artifact: "report.md", replacement: "# Verified\n"},
		{name: "omitted Markdown", artifact: "report.md", remove: true},
		{name: "omitted draft", artifact: "draft.sql", remove: true},
		{name: "unexpected artifact", artifact: "other.txt", replacement: "untrusted evidence"},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "evidence")
			store, err := NewFileArtifacts(root, nil)
			if err != nil {
				t.Fatal(err)
			}
			bundle := Bundle{Version: BundleVersion, DraftScript: "CREATE TABLE fixture (id INT);",
				Report: Report{RunID: "draft", Outcome: DraftOnly}}
			raw, err := json.Marshal(bundle)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Save(t.Context(), "draft", string(raw)); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(root, "runs", "draft", "ai")
			trust := EvidenceTrust{Digest: sha(string(raw))}
			if loaded, err := LoadEvidence(dir, trust); err != nil || !loaded.Authenticated {
				t.Fatalf("original evidence did not authenticate: %v", err)
			}
			path := filepath.Join(dir, "manifest.json")
			manifestBytes, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var manifest EvidenceManifest
			if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
				t.Fatal(err)
			}
			artifact := filepath.Join(dir, test.artifact)
			if test.remove {
				delete(manifest.Files, test.artifact)
				if err := os.Remove(artifact); err != nil {
					t.Fatal(err)
				}
			} else {
				manifest.Files[test.artifact] = sha(test.replacement)
				if err := os.WriteFile(artifact, []byte(test.replacement), 0600); err != nil {
					t.Fatal(err)
				}
			}
			edited, err := json.Marshal(manifest)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, edited, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadEvidence(dir, trust); err == nil {
				t.Fatal("inconsistent projections passed independently trusted bundle verification")
			}
		})
	}
}

func TestEvidenceMarkdownKeepsCoverageAndFindingsLiteral(t *testing.T) {
	table := "![table](https://images.invalid/table)"
	sourceValue := "![value](https://images.invalid/value)"
	observation := func(text string) StepObservation {
		return StepObservation{Kind: Accepted, Tables: []TableSnapshot{{Table: table, Rows: []map[string]Value{
			{"name": {Kind: Text, Text: text}},
		}}}}
	}
	caseResult := CaseResult{ID: "probe", Digest: "fixture", Step: 1, Verdict: EffectMismatch,
		Target: []StepObservation{observation("other")}}
	b := Bundle{Version: BundleVersion, Report: Report{RunID: "markdown", Outcome: Differences,
		SourceCoverage: []TableCoverage{{Table: table}}, Attempts: []Attempt{{Cases: []CaseResult{caseResult}}}},
		Source: []ReferenceResult{{ID: caseResult.ID, Digest: caseResult.Digest, First: []StepObservation{observation(sourceValue)}}}}
	root := filepath.Join(t.TempDir(), "evidence")
	store, err := NewFileArtifacts(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(t.Context(), "markdown", string(raw)); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "runs", "markdown", "ai")
	if evidence, err := LoadEvidence(dir, EvidenceTrust{Digest: sha(string(raw))}); err != nil || !evidence.Authenticated {
		t.Fatalf("literal report did not authenticate: %v", err)
	}
	report, err := os.ReadFile(filepath.Join(dir, "report.md"))
	if err != nil {
		t.Fatal(err)
	}
	tableMentions, valueMentions := 0, 0
	for line := range strings.SplitSeq(string(report), "\n") {
		if strings.Contains(line, table) {
			tableMentions++
		}
		if strings.Contains(line, sourceValue) {
			valueMentions++
		}
		if strings.Contains(line, "https://images.invalid/") && !strings.HasPrefix(line, "    ") {
			t.Fatalf("untrusted text was outside a literal Markdown block: %q", line)
		}
	}
	if tableMentions < 2 || valueMentions != 1 {
		t.Fatalf("expected to find original values in coverage and exceptions: %s", report)
	}

	legacy := b
	legacy.Version = legacyBundleVersion
	tampered := evidenceMarkdown(legacy)
	if err := os.WriteFile(filepath.Join(dir, "report.md"), tampered, 0600); err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(dir, "manifest.json")
	manifestBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	var manifest EvidenceManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatal(err)
	}
	manifest.Files["report.md"] = sha(string(tampered))
	manifestBytes, err = json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, manifestBytes, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadEvidence(dir, EvidenceTrust{Digest: sha(string(raw))}); err == nil {
		t.Fatal("old Markdown bytes were accepted as a current bundle's report")
	}
}

func TestFileJournalKeepsInterruptedAndUncertainLeases(t *testing.T) {
	root := filepath.Join(t.TempDir(), "leases")
	j, err := NewFileLeaseJournal(root)
	if err != nil {
		t.Fatal(err)
	}
	n := sha("protected scratch slot")
	lease, err := j.Reserve(t.Context(), n, "run-one")
	if err != nil {
		t.Fatal(err)
	}
	if err := lease.Complete(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	other, err := NewFileLeaseJournal(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Reserve(t.Context(), n, "after-crash"); err == nil {
		t.Fatal("uncertain lease cleared across journal instances")
	}
	good := sha("another slot")
	cleanup, err := other.Reserve(t.Context(), good, "cleanup")
	if err != nil {
		t.Fatal(err)
	}
	if err := cleanup.Complete(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	again, err := j.Reserve(t.Context(), good, "after-cleanup")
	if err != nil || again.Complete(t.Context(), true) != nil {
		t.Fatalf("clean lease not reusable: %v", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 1 || !strings.Contains(entries[0].Name(), n) {
		t.Fatalf("unexpected journal entries %+v %v", entries, err)
	}
}

func TestNativeOpenCannotBypassTheWorkflow(t *testing.T) {
	native := &NativeScratch{}
	if _, _, err := native.Open(t.Context(), ScratchRequest{}); err == nil {
		t.Fatal("direct native scratch execution bypassed workflow admission")
	}
}
