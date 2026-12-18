package migration

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
)

func chainProposal(t *testing.T) (Catalog, []Operation, string) {
	t.Helper()
	c := commerceCatalog("postgres", "src")
	c.Tables = nil
	var cases []string
	for i := 0; i < 8; i++ {
		n := fmt.Sprintf("node%d", i)
		parent := fmt.Sprintf("node%d", i-1)
		table := Table{Name: n, Objects: []CatalogObject{{Kind: PrimaryObject, Name: "pk_" + n, Columns: []string{"id"}, Enabled: true, Trusted: true}}}
		for j, col := range []string{"id", "qty", "parent"} {
			table.ColumnFacts = append(table.ColumnFacts, ColumnFact{Name: col, Ordinal: j + 1, NativeType: "bigint", Precision: pointer(19), Scale: pointer(0), Nullable: j == 2 || (j == 1 && i == 0)})
		}
		link, probe := "", ""
		if i > 0 {
			table.Objects = append(table.Objects, CatalogObject{Kind: ForeignObject, Name: "fk_" + n, Columns: []string{"parent"}, RefTable: parent, RefSchema: "src", RefColumns: []string{"id"}, OnUpdate: "NO ACTION", OnDelete: "NO ACTION", Enabled: true, Trusted: true})
			link = fmt.Sprintf(`,"parent":{"from":%q,"column":"id"}`, parent)
			probe = fmt.Sprintf(`{"op":"update","table":%[1]q,"values":{"qty":null},"where":{"id":{"from":%[1]q,"column":"id"}}},`, n)
		}
		c.Tables = append(c.Tables, normalizeTable(table))
		cases = append(cases, fmt.Sprintf(`{"id":%[1]q,"steps":[{"op":"insert","table":%[1]q,"values":{"id":1,"qty":2%[2]s}},{"op":"update","table":%[1]q,"values":{"qty":3},"where":{"id":{"from":%[1]q,"column":"id"}}},%[3]s{"op":"delete","table":%[1]q,"where":{"id":{"from":%[1]q,"column":"id"}}}]}`, n, link, probe))
	}
	slices.Reverse(cases)
	slices.Reverse(c.Tables)
	c.Description = describeCatalog(c)
	return c, []Operation{Insert, Update, Delete}, `{"cases":[` + strings.Join(cases, ",") + `]}`
}

func TestConnectedPlanningAndFreeze(t *testing.T) {
	c, scope, raw := chainProposal(t)
	b := Bundle{Catalog: c, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mssql"}}
	calls := 0
	cases, err := proposeTests(t.Context(), &b, scratchFixtureModel(func(r ModelRequest) (string, error) {
		calls++
		if !strings.Contains(r.Instructions, "ONE connected") || r.Role != TestAuthor || r.Correction != nil {
			t.Fatal("author request lost isolation or layout")
		}
		if calls == 1 {
			return strings.Replace(raw, `"id":{"from":"node7"`, `"id":{"from":"node1"`, 1), nil
		}
		if r.TestFeedback == nil || r.TestFeedback.Issue != "reference_own_inserted_primary_key" {
			t.Fatalf("missing repair %+v", r.TestFeedback)
		}
		return raw, nil
	}), 1)
	if err != nil || len(cases) != 1 || calls != 2 {
		t.Fatalf("author %v %+v", err, b.Report.TestRepairs)
	}
	tests, excluded, err := freeze(cases, nil, c, scope)
	if err != nil || len(excluded) != 0 || len(tests) != 1 {
		t.Fatal(err, excluded)
	}
	test := tests[0].Case
	if len(test.Steps) != 31 || test.Steps[0].Table != "node0" || test.Steps[23].Table != "node7" || test.Steps[30].Table != "node0" || nullProbe(test, 8) || !nullProbe(test, 16) {
		t.Fatal("dependency order or probe phases changed")
	}
	source, err := FreezeNames(c, c.Profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	target, err := FreezeNames(c, commerceCatalog("mssql", "dst").Profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := compileFrozen(tests, c, source, target, scope); err != nil || len(tests[0].Actions.Target) != 31 {
		t.Fatal(err)
	}
	prefix := cloneCase(test)
	prefix.Steps = prefix.Steps[:30]
	if validCase(prefix, c, scope) || !validProgram(prefix, c, scope, true) || validCase(test, c, scope[:1]) {
		t.Fatal("truncated or partial scope accepted")
	}
	prefix.Steps = prefix.Steps[:29]
	if validProgram(prefix, c, scope, true) {
		t.Fatal("arbitrary truncated program accepted")
	}
	for _, mutate := range []func(*Case){
		func(x *Case) { x.ID = "unrelated" },
		func(x *Case) { x.Steps[16].Values = map[string]Value{"parent": {Kind: Null}} },
		func(x *Case) { x.Steps[12].Values = map[string]Value{"id": {Kind: Number, Text: "4"}} },
		func(x *Case) { x.Steps[7], x.Steps[6] = x.Steps[6], x.Steps[7] },
	} {
		invalid := cloneCase(test)
		mutate(&invalid)
		if validCase(invalid, c, scope) {
			t.Fatal("unsafe long program accepted")
		}
	}
	if connectedLayout(c, scope[:2]) != nil {
		t.Fatal("partial scope promoted")
	}
	inserts, err := decodeProposal(raw)
	if err != nil {
		t.Fatal(err)
	}
	for i := range inserts {
		inserts[i].Steps = inserts[i].Steps[:1]
	}
	plan := connectedLayout(c, scope[:1])
	only, issue := connectCases(inserts, plan)
	if issue.Issue != "" || len(only.Steps) != 8 || !validCase(only, c, scope[:1]) || validCase(only, c, scope) || !strings.Contains(connectedPrompt(plan), "one insert") {
		t.Fatal("insert-only scope was not preserved", issue)
	}
	only.Steps = only.Steps[:7]
	if !validProgram(only, c, scope[:1], true) || validCase(only, c, scope[:1]) {
		t.Fatal("invalid insert prefix acceptance")
	}
	c.Tables[0].Objects = nil
	if connectedLayout(c, scope) != nil {
		t.Fatal("table without a PK promoted")
	}
}

func TestConnectedEvidence(t *testing.T) {
	c, scope, raw := chainProposal(t)
	cases, err := decodeProposal(raw)
	if err != nil {
		t.Fatal(err)
	}
	scenario, issue := connectCases(cases, connectedLayout(c, scope))
	if issue.Issue != "" {
		t.Fatal(issue)
	}
	rows := map[string]map[string]Value{}
	var observed []StepObservation
	for i, a := range scenario.Steps {
		ob := StepObservation{Step: i + 1, Kind: Accepted, Affected: pointer(1)}
		switch {
		case a.Op == Insert:
			rows[a.Table] = maps.Clone(a.Values)
			parent := Value{Kind: Null}
			if i > 0 {
				parent = Value{Kind: Number, Text: "1"}
			}
			rows[a.Table]["parent"] = parent
		case nullProbe(scenario, i):
			ob.Kind, ob.Affected, ob.Reason = Rejected, pointer(0), &Reason{RejectNull, a.Table, "qty"}
		case a.Op == Update:
			maps.Copy(rows[a.Table], a.Values)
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
	}
	source, issueCode := normalizeObservation(c, scenario, observed)
	if issueCode != "" || referenceIssue(scenario, source, source, "", "") != "" {
		t.Fatalf("reference %s %s", issueCode, referenceIssue(scenario, source, source, "", ""))
	}
	test := FrozenCase{Case: scenario, Digest: jsonDigest(scenario.Steps)}
	ref := ReferenceResult{ID: scenario.ID, Digest: test.Digest, First: source, Second: source}
	dst := CaseResult{ID: scenario.ID, Digest: test.Digest, Target: source, Verdict: MatchedAcceptance, Step: len(source)}
	if !validSavedEvidence(c, test, ref, dst) || len(coverage(c, scope, []FrozenCase{test}, []ReferenceResult{ref})) != 0 {
		t.Fatal("full evidence rejected")
	}
	for _, trial := range []struct {
		i       int
		verdict Verdict
		alter   func(*StepObservation)
	}{
		{18, ReasonMismatch, func(s *StepObservation) { s.Reason = &Reason{RejectNull, s.Reason.Table, "id"} }},
		{19, InvalidWrite, func(s *StepObservation) { s.Kind, s.Reason = Accepted, nil }},
		{22, EffectMismatch, func(s *StepObservation) { s.Tables = source[8].Tables }},
		{30, EffectMismatch, func(s *StepObservation) { s.Affected = pointer(0) }},
	} {
		dst.Target = slices.Clone(source)
		trial.alter(&dst.Target[trial.i])
		if v, step := compareCase(source, dst.Target); v != trial.verdict || step != trial.i+1 || validSavedEvidence(c, test, ref, dst) {
			t.Fatalf("missed mismatch at %d: %s %d", trial.i, v, step)
		}
		if referenceIssue(scenario, dst.Target, dst.Target, "", "") == "" {
			t.Fatal("unconfirmed source accepted")
		}
	}
	noop := slices.Clone(source)
	noop[8].Tables = noop[7].Tables
	if referenceIssue(scenario, noop, noop, "", "") != "source_update_unchanged" {
		t.Fatal("no-op update qualified")
	}
}

func TestConnectedRepairExhaustionAndDuplicateCases(t *testing.T) {
	c, scope, raw := chainProposal(t)
	b := Bundle{Catalog: c, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mysql"}}
	bad := strings.Replace(raw, "node7", "node6", 1)
	_, err := proposeTests(t.Context(), &b, scratchFixtureModel(func(r ModelRequest) (string, error) {
		if r.Role != TestAuthor || r.Correction != nil || r.TargetNames != nil {
			t.Fatal("test repair crossed the role boundary")
		}
		return bad, nil
	}), 2)
	if err == nil || b.Report.TestCalls != 3 || b.Report.DDLCalls != 0 || len(b.Report.TestRepairs) != 2 {
		t.Fatal("proposal budget or isolation failed", err)
	}
	cases, err := decodeProposal(raw)
	if err != nil {
		t.Fatal(err)
	}
	layout := connectedLayout(c, scope)
	if _, f := connectCases(cases[1:], layout); f.Issue == "" {
		t.Fatal("accepted incomplete coverage")
	}
	cases[1].Steps[2].Values = map[string]Value{"qty": {Kind: Number, Text: "42"}}
	if _, f := connectCases(cases, layout); f.Issue != "expected_one_required_null_probe" {
		t.Fatal("expected a static repair for the missing null probe", f)
	}
}

func TestConnectedNoOpRepairedBeforeFreeze(t *testing.T) {
	c, scope, raw := chainProposal(t)
	for _, value := range []string{"2", "2.00", `{"from":"node7","column":"qty"}`} {
		t.Run(value, func(t *testing.T) {
			b := Bundle{Catalog: c, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mysql"}}
			calls := 0
			reply := scratchFixtureModel(func(r ModelRequest) (string, error) {
				calls++
				if calls == 1 {
					return strings.Replace(raw, `"qty":3`, `"qty":`+value, 1), nil
				}
				f := r.TestFeedback
				if f == nil || f.Issue != "update_repeats_inserted_values" || f.Table != "node7" || f.Step != 2 || f.Operation != Update || r.Correction != nil {
					t.Fatalf("unexpected static feedback %+v", f)
				}
				return raw, nil
			})
			cases, err := proposeTests(t.Context(), &b, reply, 1)
			if err != nil || calls != 2 || len(cases) != 1 || cases[0].Steps[15].Values["qty"].Text != "3" {
				t.Fatalf("unchanged update escaped repair: %d calls, %v", calls, err)
			}
		})
	}
}

func TestConnectedUpdatePreservesPossibleChanges(t *testing.T) {
	c, scope, raw := chainProposal(t)
	cases, err := decodeProposal(raw)
	if err != nil {
		t.Fatal(err)
	}
	first := cases[0].Steps
	if first[0].Table != "node7" {
		t.Fatal("expected last child first")
	}
	layout := connectedLayout(c, scope)
	if !strings.Contains(connectedPrompt(layout), `"node0" primary key ["id"], omit the null probe.`) {
		t.Fatal("optional-only table was asked to supply a probe")
	}
	// One unchanged field must not invalidate a multi-column change.
	first[1].Values["parent"] = first[0].Values["parent"]
	if _, f := connectCases(cases, layout); f.Issue != "" {
		t.Fatal(f)
	}
	delete(first[1].Values, "qty")
	if _, f := connectCases(cases, layout); f.Issue != "update_repeats_inserted_values" {
		t.Fatal(f)
	}
	// With a cascading parent update, the original value may now differ.
	for i, obj := range c.Tables[0].Objects {
		if obj.Kind == ForeignObject {
			c.Tables[0].Objects[i].OnUpdate = "CASCADE"
		}
	}
	if _, f := connectCases(cases, connectedLayout(c, scope)); f.Issue != "" {
		t.Fatal(f)
	}
}
