package migration_test

import (
	"encoding/json"
	"strings"
	"testing"

	m "github.com/johndauphine/smt/experimental/migration"
	"github.com/johndauphine/smt/schema"
)

func TestHostHoldoutsStayBlindAndReplayWithoutModels(t *testing.T) {
	req, deps, factory, translator, tester := routeFixture(t, firstScript, correctedScript)
	req.Scope = m.Scope{}
	req.Holdouts = []m.Case{{ID: "held_probe", Steps: []m.Action{
		{Op: m.Insert, Table: "Route", Values: map[string]m.Value{}},
		{Op: m.Insert, Table: "Stop", Values: map[string]m.Value{
			"RouteID": {Kind: m.Reference, From: "Route", Column: "RouteID"},
			"StopNo":  {Kind: m.Number, Text: "2.75"},
		}},
	}}}
	factory.filter = func(_ m.ScratchRequest, test m.FrozenCase, observed []m.StepObservation) []m.StepObservation {
		if test.Case.ID == "held_probe" && len(translator.calls) != 2 {
			t.Fatal("held-out actions reached a scratch adapter during correction")
		}
		return observed
	}
	result, err := m.Plan(t.Context(), req, deps)
	r := result.Bundle.Report
	if err != nil || r.Outcome != m.Differences || r.DDLCalls != 2 || r.Selected == nil || *r.Selected != 1 ||
		r.Holdout == nil || r.Holdout.Cases[0].Verdict != m.EffectMismatch ||
		len(r.Required) != 1 || r.Required[0] != m.Insert || r.Counts.Different != 0 {
		t.Fatalf("held-out evidence failed to gate approval: %s / %v", r.Outcome, err)
	}
	for _, request := range append(translator.calls, tester.calls...) {
		raw, err := json.Marshal(request)
		if err != nil || strings.Contains(string(raw), "2.75") || strings.Contains(string(raw), "held_probe") {
			t.Fatal("held-out action disclosed to a model")
		}
	}
	if _, err := m.VerifiedSQL(result.Bundle); err == nil {
		t.Fatal("a held-out difference allowed verified SQL export")
	}
	fresh, err := m.Replay(t.Context(), "held_replay", result.Bundle, result.Digest,
		m.ReplayDependencies{Scratch: factory, Artifacts: &m.MemoryArtifacts{}})
	if err != nil || fresh.Bundle.Report.Outcome != m.Differences || fresh.Bundle.Report.Holdout == nil ||
		fresh.Bundle.Report.Holdout.Cases[0].Verdict != m.EffectMismatch ||
		fresh.Bundle.Report.DDLCalls != 0 || fresh.Bundle.Report.TestCalls != 0 {
		t.Fatalf("host replay lost held-out evidence: %s / %v", fresh.Bundle.Report.Outcome, err)
	}
}

func TestHostStableSchemaRendererRequiresNoMigrationDependencies(t *testing.T) {
	renderer, err := schema.NewRenderer(schema.Options{TargetDialect: "postgres", SourceDialect: "postgres", Schema: "app"})
	if err != nil {
		t.Fatal(err)
	}
	table := schema.Table{Name: "route", Columns: []schema.Column{{Name: "id", DataType: "bigint"}}}
	a, err := renderer.CreateTable(table)
	if err != nil {
		t.Fatal(err)
	}
	b, err := renderer.CreateTable(table)
	if err != nil || a.SQL != b.SQL || !strings.Contains(a.SQL, `"app"."route"`) || !strings.Contains(strings.ToUpper(a.SQL), "BIGINT") {
		t.Fatalf("stable renderer changed its deterministic contract: %q / %q / %v", a.SQL, b.SQL, err)
	}
}

func TestHostReplaysARecordedUnverifiedCaseAndRequiresFreshSourceProof(t *testing.T) {
	req, deps, factory, _, _ := routeFixture(t, correctedScript)
	factory.filter = func(r m.ScratchRequest, test m.FrozenCase, observed []m.StepObservation) []m.StepObservation {
		if r.Side == m.TargetSide && test.Case.ID == "route_explicit_identity" {
			observed[0].Affected = nil
		}
		return observed
	}
	result, err := m.Plan(t.Context(), req, deps)
	if err != nil || result.Bundle.Report.Outcome != m.Incomplete || result.Bundle.Report.Counts.Unverified != 1 {
		t.Fatalf("initial observation was not recorded as unverified: %v / %s", err, result.Bundle.Report.Outcome)
	}
	if err := m.CheckReplayEvidence(result.Bundle, strings.ToUpper(result.Digest)); err != nil {
		t.Fatalf("authenticated incomplete evidence could not be replayed: %v", err)
	}
	fresh, err := m.Replay(t.Context(), "incomplete_replay", result.Bundle, strings.ToUpper(result.Digest),
		m.ReplayDependencies{Scratch: factory, Artifacts: &m.MemoryArtifacts{}})
	if err != nil || fresh.Bundle.Report.Outcome != m.Incomplete || fresh.Bundle.Report.Counts.Unverified != 1 {
		t.Fatalf("replay changed missing evidence into a match or operational failure: %v", err)
	}
	req, deps, _, _, _ = routeFixture(t, correctedScript)
	verified, err := m.Plan(t.Context(), req, deps)
	if err != nil || verified.Bundle.Report.Outcome != m.VerifiedForSuite {
		t.Fatal("test needs a verified baseline")
	}
	verified.Bundle.ReplaySource = nil
	if _, err := m.VerifiedSQL(verified.Bundle); err == nil {
		t.Fatal("selected SQL exported without exact fresh source observations")
	}
}
