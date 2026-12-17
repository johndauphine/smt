package config

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestMigrationProfileRoundTrip(t *testing.T) {
	raw := `
source: {host: source.invalid, database: sample}
ai_migration:
  provider: fixture
  scratch: {source: slot-a}
  connections:
    slot-a: {type: mssql, host: lab.invalid, database: fixture, user: restricted, password: "${env:SMT_TEST_UNUSED_AIMIGRATION}"}
`
	cfg, err := LoadBytes([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SchemaGeneration.Mode != "" || cfg.AIMigration == nil {
		t.Fatal("omission or AI configuration lost")
	}
	profile, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := InspectGeneration(profile)
	if err != nil || intent.Mode != "" || intent.Migration.Connections["slot-a"].Password != "${env:SMT_TEST_UNUSED_AIMIGRATION}" {
		t.Fatalf("invalid profile round trip: %v", err)
	}
	sanitized := cfg.SanitizedYAML()
	if strings.Contains(sanitized, "lab.invalid") || strings.Contains(sanitized, "SMT_TEST_UNUSED_AIMIGRATION") {
		t.Fatal("scratch metadata leaked into history")
	}
	explicit, err := LoadBytes([]byte(raw + "\nschema_generation: {mode: deterministic}"))
	if err != nil {
		t.Fatal(err)
	}
	profile, err = yaml.Marshal(explicit)
	if err != nil {
		t.Fatal(err)
	}
	intent, err = InspectGeneration(profile)
	if err != nil || intent.Mode != "deterministic" {
		t.Fatal("explicit deterministic pin did not survive")
	}
}

func TestMigrationRequiredOperationSelection(t *testing.T) {
	for _, value := range []string{"[insert, update, delete]", "[update, delete]"} {
		input := "ai_migration:\n  provider: fixture\n  required_operations: " + value
		selected, err := InspectGeneration([]byte(input))
		if err != nil || len(selected.Migration.RequiredOperations) < 2 {
			t.Fatalf("valid operation scope was lost: %s / %v", value, err)
		}
	}
	for _, value := range []string{"[]", "[insert, insert]", "[merge]", "insert"} {
		_, err := InspectGeneration([]byte("ai_migration:\n  provider: fixture\n  required_operations: " + value))
		if err == nil {
			t.Fatalf("invalid operation scope was accepted: %s", value)
		}
	}
}
