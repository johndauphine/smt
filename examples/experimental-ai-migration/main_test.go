package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/johndauphine/smt/experimental/migration"
)

func TestSyntheticHostPublishesPortableEvidence(t *testing.T) {
	path := t.TempDir()
	if err := os.Chmod(path, 0700); err != nil {
		t.Fatal(err)
	}
	first, fresh, err := run(t.Context(), path)
	if err != nil || first.Bundle.Report.Outcome != migration.VerifiedForSuite ||
		fresh.Bundle.Report.Outcome != migration.VerifiedForSuite || fresh.Bundle.ParentDigest != first.Digest ||
		fresh.Bundle.Report.DDLCalls != 0 || fresh.Bundle.Report.TestCalls != 0 {
		t.Fatalf("example did not produce model-free replay: %v", err)
	}
	loaded, err := migration.LoadEvidence(filepath.Join(path, "runs", "go-example", "ai"), migration.EvidenceTrust{Digest: first.Digest})
	if err != nil || !loaded.Authenticated || loaded.Bundle.Report.Counts.Matched != 1 {
		t.Fatalf("example evidence could not be authenticated: %v", err)
	}
	sql, err := migration.VerifiedSQL(loaded.Bundle)
	if err != nil || sql != createSQL {
		t.Fatalf("example changed the candidate bytes: %q / %v", sql, err)
	}
}
