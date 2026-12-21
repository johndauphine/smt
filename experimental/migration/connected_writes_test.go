package migration

import (
	"strings"
	"testing"
)

func writeScenario(t *testing.T) (Catalog, []Operation, Case) {
	t.Helper()
	c, scope, raw := chainProposal(t)
	c.Settings = sharedFixture("postgres", emailCheck).Settings
	cases, err := decodeProposal(raw)
	if err != nil {
		t.Fatal(err)
	}
	scenario, issue := connectCases(cases, proposalLayout(c, scope))
	if issue.Issue != "" {
		t.Fatal(issue)
	}
	return c, scope, scenario
}

func TestSharedWriteScopeAndEvidence(t *testing.T) {
	c, scope, scenario := writeScenario(t)
	p := EngineProfile{Engine: "mysql", Version: fixtureVersion("mysql"), SharedWrites: true}
	if !targetPairAllowed(c, p, scope) {
		t.Fatal("connected writes unavailable")
	}
	for _, partial := range [][]Operation{scope[:1], scope[:2], scope[1:], {Insert, Delete}, {Insert, Insert, Update, Delete}} {
		if targetPairAllowed(c, p, partial) {
			t.Fatalf("admitted %v", partial)
		}
	}
	p.SharedInserts = true
	if targetPairAllowed(c, p, scope) || targetPairAllowed(c, p, scope[:1]) {
		t.Fatal("ambiguous projection")
	}
	p.SharedInserts = false
	source, err := FreezeNames(c, c.Profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	target, err := FreezeNames(c, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CompileCase(scenario, c, source, target, scope); err != nil {
		t.Fatal(err)
	}
	separate := Case{ID: "reject_other", Steps: []Action{scenario.Steps[0], scenario.Steps[8]}}
	if !validCase(separate, c, scope) {
		t.Fatal("invalid test fixture")
	}
	if _, err := CompileCase(separate, c, source, target, scope); err == nil {
		t.Fatal("independent mutations accepted")
	}
	b := Bundle{Hybrid: true, Catalog: c, SourceNames: source, TargetNames: target, Tests: []FrozenCase{{Case: scenario}}, Report: Report{Required: scope, Limitations: sharedScopeLimits(c, p.Engine, scope)}}
	if !validSharedEvidence(b) || !strings.Contains(b.Report.Limitations[0], "direct updates") {
		t.Fatal("missing bounded scope")
	}
	b.Report.Limitations = sharedLimits(c, p.Engine)
	if validSharedEvidence(b) {
		t.Fatal("insert limitations accepted for full scope")
	}
	b.Report.Limitations = sharedScopeLimits(c, p.Engine, scope)
	b.Tests[0].Case.Steps = scenario.Steps[:len(scenario.Steps)-1]
	if validSharedEvidence(b) {
		t.Fatal("lost trailing delete")
	}
	b.Tests = nil
	if validSharedEvidence(b) {
		t.Fatal("no connected evidence")
	}
	c.Tables[0].Objects = nil
	if targetPairAllowed(c, p, scope) {
		t.Fatal("admitted table without a selector")
	}
}

func TestConnectedClockRepairBeforeFreeze(t *testing.T) {
	c, scope, raw := chainProposal(t)
	c.Engine = "mysql"
	tail := &c.Tables[0]
	tail.ColumnFacts = append(tail.ColumnFacts, ColumnFact{Name: "modified", Ordinal: 4, NativeType: "timestamp", TimeScale: pointer(0), HasDefault: true, Default: "CURRENT_TIMESTAMP", OnUpdateClock: true})
	*tail = normalizeTable(*tail)
	b := Bundle{Catalog: c, Hybrid: true, TargetNames: NameMap{Profile: EngineProfile{Engine: "postgres", SharedWrites: true}}, Report: Report{Required: scope, SourceEngine: "mysql", TargetEngine: "postgres"}}
	role := scratchFixtureModel(func(r ModelRequest) (string, error) {
		if r.Role != TestAuthor || r.TargetProfile.SharedWrites || !strings.Contains(r.Instructions, `For "node7" give "modified"`) {
			t.Fatal("clock instructions or role separation lost")
		}
		if r.TestFeedback == nil {
			return raw, nil
		}
		f := *r.TestFeedback
		if f.Issue != "explicit_clock_change_required" || f.Table != "node7" || f.Column != "modified" || f.Step != 2 || f.Operation != Update {
			t.Fatal(f)
		}
		fixed := strings.Replace(raw, `"qty":2`, `"qty":2,"modified":{"bind":"local_timestamp","value":"2024-02-29T10:00:00"}`, 1)
		return strings.Replace(fixed, `"qty":3`, `"qty":3,"modified":{"bind":"local_timestamp","value":"2024-02-29T11:00:00"}`, 1), nil
	})
	cases, err := proposeTests(t.Context(), &b, role, 1)
	if err != nil || len(cases) != 1 || b.Report.TestCalls != 2 || !connectedClocks(c, cases[0])[[2]string{"node7", "modified"}] {
		t.Fatalf("clock repair failed %v %+v", err, b.Report.TestRepairs)
	}
	bad := cloneCase(cases[0])
	bad.Steps[15].Values["modified"] = Value{Kind: LocalTimestamp, Text: "2040-01-01T00:00:00"}
	if f := reviewSharedCases([]Case{bad}, c, b.TargetNames.Profile); f.Issue != "outside_shared_write_domain" || f.Operation != Update || f.Column != "modified" {
		t.Fatal(f)
	}
}

func TestConnectedClockObservations(t *testing.T) {
	c, _, scenario := writeScenario(t)
	c.Engine = "mysql"
	clock := ColumnFact{Name: "modified", NativeType: "timestamp", TimeScale: pointer(0), HasDefault: true, Default: "CURRENT_TIMESTAMP", OnUpdateClock: true}
	c.Tables[0].ColumnFacts = append(c.Tables[0].ColumnFacts, clock)
	table := c.Tables[0].Name
	key := [2]string{table, clock.Name}
	insert, update := scenario.Steps[7], scenario.Steps[15]
	if insert.Table != table || update.Table != table || !strings.Contains(sharedMutationInstructions(c), clock.Name) {
		t.Fatal("missing clock instructions")
	}
	p := EngineProfile{Engine: "postgres", SharedWrites: true}
	if f := reviewMutationInputs(c, scenario, p); f.Issue != "explicit_clock_change_required" || f.Table != table || f.Column != clock.Name {
		t.Fatal(f)
	}
	if f := reviewMutationInputs(c, scenario, EngineProfile{Engine: "mysql"}); f.Issue != "" {
		t.Fatal(f)
	}
	if connectedClocks(c, scenario)[key] {
		t.Fatal("observed an implicit clock as exact")
	}
	insert.Values[clock.Name] = Value{Kind: LocalTimestamp, Text: "2024-02-29T10:00:00"}
	if connectedClocks(c, scenario)[key] {
		t.Fatal("observed an implicit automatic update as exact")
	}
	update.Values[clock.Name] = Value{Kind: LocalTimestamp, Text: "2024-02-29T10:00:00.0"}
	if f := reviewMutationInputs(c, scenario, p); f.Issue != "explicit_clock_change_required" {
		t.Fatal("equivalent timestamps accepted")
	}
	update.Values[clock.Name] = Value{Kind: LocalTimestamp, Text: "2024-02-29T11:00:00"}
	if f := reviewMutationInputs(c, scenario, p); f.Issue != "" || !connectedClocks(c, scenario)[key] {
		t.Fatal("lost explicit clock", f)
	}
	c.Tables[0].ColumnFacts[3].OnUpdateClock = false
	delete(insert.Values, clock.Name)
	if f := reviewMutationInputs(c, scenario, p); f.Issue != "explicit_clock_change_required" {
		t.Fatal("volatile start accepted")
	}
	insert.Values[clock.Name] = Value{Kind: LocalTimestamp, Text: "2024-02-29T10:00:00"}
	scenario.Steps = scenario.Steps[:8]
	scenario.ID = connectedInsertID
	if connectedClocks(c, scenario)[key] {
		t.Fatal("changed historical insert-only observation")
	}
}

func TestConnectedUnsignedSelector(t *testing.T) {
	c, scope, scenario := writeScenario(t)
	c.Engine = "mysql"
	tab := &c.Tables[0]
	id := &tab.ColumnFacts[0]
	id.NativeType, id.Unsigned = "bigint unsigned", true
	id.Identity = &IdentityFact{Mode: "by_default", Seed: "1", Increment: "1"}
	delete(scenario.Steps[7].Values, "id")
	ref := scenario.Steps[15].Where["id"]
	if referenceTypeAllowed(c, *tab, "id", ref) || !validCase(scenario, c, scope) {
		t.Fatal("selector exception must be local to the generated key")
	}
	scenario.Steps[15].Values["qty"] = ref
	if validCase(scenario, c, scope) {
		t.Fatal("unsigned reference used as data")
	}
	if ownGeneratedSelector("mysql", *tab, "id", Value{Kind: Reference, From: "node0", Column: "id"}) {
		t.Fatal("cross-table reference")
	}
	id.Identity.Seed = "7"
	if ownGeneratedSelector("mysql", *tab, "id", ref) {
		t.Fatal("non-unit seed")
	}
	params := []Parameter{{Value: ref, Producer: 8}}
	rows := map[int]map[string]Value{8: {"id": {Kind: Number, Text: "1"}}}
	if args, err := scratchArguments(params, rows); err != nil || args[0] != int64(1) {
		t.Fatal(args, err)
	}
	rows[8]["id"] = Value{Kind: Number, Text: "9223372036854775808"}
	if _, err := scratchArguments(params, rows); err == nil {
		t.Fatal("unsigned overflow bound")
	}
}

func TestConnectedRequiresDirectChange(t *testing.T) {
	_, _, scenario := writeScenario(t)
	step := scenario.Steps[8]
	snap := func(qty, generated string) []TableSnapshot {
		return []TableSnapshot{{Table: step.Table, Rows: []map[string]Value{{"qty": {Kind: Number, Text: qty}, "generated": {Kind: Number, Text: generated}}}}}
	}
	if !assignmentChanged(step, snap("2", "4"), snap("3", "6")) || assignmentChanged(step, snap("2", "4"), snap("2", "6")) || assignmentChanged(step, nil, snap("3", "6")) {
		t.Fatal("update needs an observable change to an assigned field")
	}
}
