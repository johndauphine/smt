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

func TestCreateRoutingKeepsLegacyFlowMappingTemplates(t *testing.T) {
	t.Setenv("SMT_LEGACY_FLOW_PASSWORD", "fixture")
	raw := []byte(`
source: {type: postgres, host: localhost, database: source, user: reader, password: ${SMT_LEGACY_FLOW_PASSWORD}}
target: {type: postgres}
`)
	if _, err := InspectGeneration(raw); err == nil {
		t.Fatal("fixture unexpectedly parses before template substitution")
	}
	intent, err := InspectCreateGeneration(raw)
	if err != nil || intent.Mode != "" || intent.Migration != nil {
		t.Fatalf("legacy flow values changed generation routing: %+v, %v", intent, err)
	}
	cfg, err := LoadBytes(raw)
	if err != nil || cfg.Source.Password != "fixture" {
		t.Fatalf("legacy flow configuration did not load: %v", err)
	}
	withAI := append(raw, []byte("ai_migration: {provider: fixture}\n")...)
	if _, err := InspectCreateGeneration(withAI); err == nil {
		t.Fatal("legacy template substitution admitted AI routing from malformed raw YAML")
	}
}

func TestTestAuthorRepairBudget(t *testing.T) {
	for _, limit := range []string{"0", "1", "2", "3", "-1"} {
		intent, err := InspectGeneration([]byte("ai_migration:\n  provider: fixture\n  max_test_repairs: " + limit))
		if limit == "3" || limit == "-1" {
			if err == nil {
				t.Fatalf("unbounded repair setting %q", limit)
			}
		} else if err != nil || intent.Migration.MaxTestRepairs != int(limit[0]-'0') {
			t.Fatalf("lost repair budget %q: %v", limit, err)
		}
	}
}
