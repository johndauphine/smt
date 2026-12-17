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
