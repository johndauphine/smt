package migration

// Tests for issues 260 and 261: connected updates may change only columns
// no foreign key ties to a single parent row, and a connected scenario that
// fails on the source earns the test author one observation-free repair.

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
)

// chainTable returns the named table of a chain catalog for editing.
func chainTable(t *testing.T, c *Catalog, name string) *Table {
	t.Helper()
	for i := range c.Tables {
		if c.Tables[i].Name == name {
			return &c.Tables[i]
		}
	}
	t.Fatalf("no table %s", name)
	return nil
}

func TestConnectedLayoutLeavesLinksUnchanged(t *testing.T) {
	c, scope, raw := chainProposal(t)
	layout := connectedLayout(c, scope)
	prompt := connectedPrompt(layout)
	for _, want := range []string{
		`"node7" primary key ["id"], update columns ["qty"], choose one null probe from ["qty"].`,
		`"node0" primary key ["id"], update columns ["qty" "parent"], omit the null probe.`,
	} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("prompt lacks %q:\n%s", want, prompt)
		}
	}

	// A new proposal may not name a foreign key column, even unchanged.
	cases, err := decodeProposal(raw)
	if err != nil {
		t.Fatal(err)
	}
	first := cases[0].Steps
	first[1].Values["parent"] = first[0].Values["parent"]
	if _, f := connectCases(cases, layout); f.Issue != "update_outside_listed_columns" || f.Table != "node7" || f.Step != 2 {
		t.Fatalf("foreign key update accepted: %+v", f)
	}

	// A frozen case from an earlier run still replays: check, which
	// compilation and replay use, accepts any writable column.
	delete(first[1].Values, "parent")
	scenario, f := connectCases(cases, layout)
	if f.Issue != "" {
		t.Fatal(f)
	}
	scenario.Steps[15].Values["parent"] = Value{Kind: Reference, From: "node6", Column: "id"}
	if scenario.Steps[15].Table != "node7" || !validCase(scenario, c, scope) {
		t.Fatal("a recorded foreign key update no longer replays")
	}

	// A link table, here a required foreign key and nothing else, has no
	// changeable column, so the run falls back to independent cases.
	link := chainTable(t, &c, "node3")
	link.ColumnFacts = slices.DeleteFunc(link.ColumnFacts, func(col ColumnFact) bool { return col.Name == "qty" })
	link.ColumnFacts[1].Nullable = false
	if connectedLayout(c, scope) != nil {
		t.Fatal("link table promoted to the connected layout")
	}
}

func TestConnectedLayoutLeavesReferencedColumnsUnchanged(t *testing.T) {
	c, scope, _ := chainProposal(t)
	child := chainTable(t, &c, "node1")
	for i, obj := range child.Objects {
		if obj.Kind == ForeignObject {
			child.Objects[i].RefColumns = []string{"qty"}
		}
	}
	changeable := func() []string {
		for _, table := range connectedLayout(c, scope) {
			if table.name == "node0" {
				return table.changeable
			}
		}
		t.Fatal("node0 missing from the layout")
		return nil
	}
	// The child row still exists when the parent update runs.
	if got := changeable(); !slices.Equal(got, []string{"parent"}) {
		t.Fatalf("referenced column left changeable: %q", got)
	}
	// A cascading update carries the new value to the child.
	for i, obj := range child.Objects {
		if obj.Kind == ForeignObject {
			child.Objects[i].OnUpdate = "CASCADE"
		}
	}
	if got := changeable(); !slices.Equal(got, []string{"qty", "parent"}) {
		t.Fatalf("cascading reference still refused: %q", got)
	}
}

// simulateChain plays a connected scenario against an in-memory copy of a
// chain catalog. poison may reject one step with a reason; observation then
// stops, as a real source does. Null probes are rejected and later writes
// continue, as the observer reports them.
func simulateChain(c Catalog, steps []Action, poison func(int, Action) *Reason) []StepObservation {
	rows := map[string]map[string]Value{}
	resolve := func(values map[string]Value) map[string]Value {
		out := maps.Clone(values)
		for col, v := range out {
			if v.Kind == Reference {
				out[col] = Value{Kind: Number, Text: "1"}
			}
		}
		return out
	}
	var observed []StepObservation
	for i, a := range steps {
		ob := StepObservation{Step: i + 1, Kind: Accepted, Affected: pointer(1)}
		probe := a.Op == Update && len(a.Values) == 1 && a.Values[sortedKeys(a.Values)[0]].Kind == Null
		switch reason := poison(i, a); {
		case reason != nil:
			ob.Kind, ob.Affected, ob.Reason = Rejected, pointer(0), reason
		case probe:
			ob.Kind, ob.Affected, ob.Reason = Rejected, pointer(0), &Reason{RejectNull, a.Table, sortedKeys(a.Values)[0]}
		case a.Op == Insert:
			rows[a.Table] = resolve(a.Values)
			if _, ok := rows[a.Table]["parent"]; !ok {
				rows[a.Table]["parent"] = Value{Kind: Null}
			}
		case a.Op == Update:
			maps.Copy(rows[a.Table], resolve(a.Values))
		case a.Op == Delete:
			delete(rows, a.Table)
		}
		for _, table := range c.Tables {
			snap := TableSnapshot{Table: table.Name, Rows: []map[string]Value{}}
			if row := rows[table.Name]; row != nil {
				snap.Rows = append(snap.Rows, maps.Clone(row))
			}
			ob.Tables = append(ob.Tables, snap)
		}
		observed = append(observed, ob)
		if ob.Kind == Rejected && ob.Reason.Category != RejectNull {
			break
		}
	}
	return observed
}

func TestConnectedRepairNamesOnlyTheAuthorsStep(t *testing.T) {
	c, scope, raw := chainProposal(t)
	cases, err := decodeProposal(raw)
	if err != nil {
		t.Fatal(err)
	}
	layout := connectedLayout(c, scope)
	scenario, f := connectCases(cases, layout)
	if f.Issue != "" {
		t.Fatal(f)
	}
	reference := func(at int) ReferenceResult {
		observed := simulateChain(c, scenario.Steps, func(i int, a Action) *Reason {
			if i == at {
				return &Reason{RejectRange, a.Table, "qty"}
			}
			return nil
		})
		first, issue := normalizeObservation(c, scenario, observed)
		return ReferenceResult{First: first, Second: first, Issue: referenceIssue(scenario, first, first, issue, issue)}
	}
	if clean := reference(-1); clean.Issue != "" {
		t.Fatalf("clean scenario failed on the source: %s", clean.Issue)
	}
	// Steps: inserts node0..7 at 0-7, updates at 8-15, null probes for
	// node1..7 at 16-22 and deletes node7..0 at 23-30.
	for _, trial := range []struct {
		at    int
		table string
		step  int
		op    Operation
	}{
		{2, "node2", 1, Insert},
		{11, "node3", 2, Update},
		{25, "node5", 4, Delete},
		{30, "node0", 3, Delete},
	} {
		ref := reference(trial.at)
		got, ok := connectedRepair(scenario, ref, layout)
		want := TestFeedback{Issue: connectedRepairIssue, Table: trial.table, Step: trial.step, Operation: trial.op}
		if !ok || got != want {
			t.Errorf("step %d (%s): got %+v %v, want %+v", trial.at, ref.Issue, got, ok, want)
		}
	}

	// A null probe the source accepted is the author's third step.
	observed := simulateChain(c, scenario.Steps, func(int, Action) *Reason { return nil })
	observed[19].Kind, observed[19].Affected, observed[19].Reason = Accepted, pointer(1), nil
	first, issue := normalizeObservation(c, scenario, observed)
	probe := ReferenceResult{First: first, Second: first, Issue: referenceIssue(scenario, first, first, issue, issue)}
	if got, ok := connectedRepair(scenario, probe, layout); !ok || got.Table != "node4" || got.Step != 3 || got.Operation != Update {
		t.Fatalf("accepted null probe: %+v %v (%s)", got, ok, probe.Issue)
	}

	// A rejection SMT cannot attribute is located by collectReference.
	unattributed := ReferenceResult{Issue: "source_observation_incomplete", repairStep: 13}
	if got, ok := connectedRepair(scenario, unattributed, layout); !ok || got.Table != "node4" || got.Step != 2 {
		t.Fatalf("unattributed rejection: %+v %v", got, ok)
	}

	// No single step is to blame: no repair.
	disagree := reference(11)
	disagree.Second = disagree.Second[:5]
	disagree.Issue = "source_observations_disagree"
	for name, ref := range map[string]ReferenceResult{
		"passed":     reference(-1),
		"disagree":   disagree,
		"incomplete": {Issue: "source_observation_incomplete", First: disagree.First, Second: disagree.First},
		"past end":   {Issue: "source_observation_incomplete", repairStep: len(scenario.Steps) + 1},
	} {
		if got, ok := connectedRepair(scenario, ref, layout); ok {
			t.Errorf("%s: repair offered %+v", name, got)
		}
	}
}

// chainScratch is a source-only scratch factory over simulateChain. The
// run never reaches a target: the translator stops it first.
type chainScratch struct {
	c      Catalog
	poison func(int, Action) *Reason
	opened int
}

func (s *chainScratch) Validate(context.Context, ValidationRequest) (bool, error) { return false, nil }

func (s *chainScratch) Open(_ context.Context, r ScratchRequest) (ScratchSession, Build, error) {
	if r.Side != SourceSide {
		return nil, Build{}, errors.New("target opened")
	}
	s.opened++
	return chainSession{s}, Build{Fidelity: FidelityPass, CatalogKey: "chain"}, nil
}

type chainSession struct{ s *chainScratch }

func (chainSession) Close(context.Context) error { return nil }

func (c chainSession) Observe(_ context.Context, test FrozenCase) ([]StepObservation, error) {
	return simulateChain(c.s.c, test.Case.Steps, c.s.poison), nil
}

func TestPlanRepairsAConnectedScenarioOnce(t *testing.T) {
	c, scope, raw := chainProposal(t)
	// The first proposal moves node3's quantity out of range; the source
	// rejects it with a reason SMT cannot attribute to a catalog object.
	poisoned := strings.Replace(raw, `"values":{"qty":3},"where":{"id":{"from":"node3"`, `"values":{"qty":999},"where":{"id":{"from":"node3"`, 1)
	if poisoned == raw {
		t.Fatal("fixture did not change")
	}
	poison := func(_ int, a Action) *Reason {
		if a.Op == Update && a.Values["qty"].Text == "999" {
			return &Reason{RejectCheck, a.Table, "ck_unknown"}
		}
		return nil
	}
	run := func(t *testing.T, replies ...string) (Result, error, []ModelRequest) {
		var requests []ModelRequest
		author := scratchFixtureModel(func(r ModelRequest) (string, error) {
			requests = append(requests, r)
			return replies[min(len(requests), len(replies))-1], nil
		})
		translator := scratchFixtureModel(func(ModelRequest) (string, error) { return "", errors.New("stop here") })
		req := Request{RunID: "connected_repair", SourceEngine: c.Engine, TargetEngine: "mssql",
			TargetProfile: EngineProfile{Engine: "mssql", Version: fixtureVersion("mssql")}, Scope: Scope{Required: scope}}
		deps := Dependencies{Source: scratchFixtureCatalog{c}, Scratch: &chainScratch{c: c, poison: poison},
			TestAuthor: author, Translator: translator, Artifacts: &MemoryArtifacts{}}
		result, err := Plan(t.Context(), req, deps)
		return result, err, requests
	}

	t.Run("repaired", func(t *testing.T) {
		result, err, requests := run(t, poisoned, raw)
		var failure *RunError
		if errors.As(err, &failure) && failure.Stage == StageReference {
			t.Fatalf("repair not offered: %v", err)
		}
		want := TestFeedback{Issue: connectedRepairIssue, Table: "node3", Step: 2, Operation: Update}
		if len(requests) != 2 || requests[1].TestFeedback == nil || *requests[1].TestFeedback != want {
			t.Fatalf("author requests %d, feedback %+v", len(requests), requests[len(requests)-1].TestFeedback)
		}
		r := result.Bundle.Report
		if r.TestCalls != 2 || len(r.TestRepairs) != 1 || r.TestRepairs[0] != want {
			t.Fatalf("report %d calls, repairs %+v", r.TestCalls, r.TestRepairs)
		}
		// The suite that reached translation is the repaired one.
		if len(result.Bundle.Source) != 1 || result.Bundle.Source[0].Issue != "" {
			t.Fatalf("reference %+v", result.Bundle.Source)
		}
		// The feedback carries no source observation.
		for _, leak := range []string{"ck_unknown", "999", "check"} {
			if strings.Contains(requests[1].TestFeedback.Issue+requests[1].TestFeedback.Column, leak) {
				t.Fatalf("feedback leaks %q", leak)
			}
		}
	})

	t.Run("one repair only", func(t *testing.T) {
		result, err, requests := run(t, poisoned, poisoned)
		var failure *RunError
		if !errors.As(err, &failure) || failure.Stage != StageReference || failure.Code != "source_observation_incomplete" {
			t.Fatalf("second failure did not stop the run: %v", err)
		}
		if len(requests) != 2 || len(result.Bundle.Report.TestRepairs) != 1 {
			t.Fatalf("author requests %d, repairs %+v", len(requests), result.Bundle.Report.TestRepairs)
		}
	})
}
