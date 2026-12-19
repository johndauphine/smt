package migration

// Tests for phase 4 milestone 2: the gap list the test author sees, the
// advisory coverage review, and the rejection cases a connected proposal
// may add beside its one case per table.

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/ddl/gaps"
)

// chainGaps are two gaps on the chain fixture: a default on node2.qty and
// a check on node5.
func chainGaps() []GapReport {
	return []GapReport{
		{ID: "default:node2:qty", Kind: gaps.Default, Table: "node2", Site: "qty", TargetTable: "hidden_table", TargetSite: "hidden_column", Status: "unverified"},
		{ID: "check:node5:ck_node5", Kind: gaps.Check, Table: "node5", Site: "ck_node5", TargetTable: "hidden_table", TargetSite: "hidden_check", Status: "unverified"},
	}
}

func TestTestGapsCarrySourceNamesOnly(t *testing.T) {
	got := testGaps(append(chainGaps(), GapReport{ID: "computed:x:y", Kind: gaps.Computed, Table: "x", Site: "y"}))
	want := []TestGap{
		{ID: "default:node2:qty", Kind: gaps.Default, Table: "node2", Column: "qty"},
		{ID: "check:node5:ck_node5", Kind: gaps.Check, Table: "node5", Check: "ck_node5"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("test gaps %+v", got)
	}
	if testGaps(nil) != nil {
		t.Fatal("a gap-free run sent an empty list")
	}
}

func TestAuthorRequestListsGapsOnlyInHybridRuns(t *testing.T) {
	c, scope, _ := chainProposal(t)
	b := Bundle{Catalog: c, Hybrid: true, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mssql", Gaps: chainGaps()}}
	author := modelRequest(b, TestAuthor, nil)
	if len(author.TestGaps) != 2 || !strings.Contains(author.Instructions, `For a "default" gap`) || !strings.Contains(author.Instructions, rejectionPrefix) {
		t.Fatalf("hybrid author request lacks its gaps: %+v", author.TestGaps)
	}
	if translator := modelRequest(b, Translator, nil); translator.TestGaps != nil {
		t.Fatal("translator request carried the author's gap list")
	}
	b.Hybrid = false
	if plain := modelRequest(b, TestAuthor, nil); plain.TestGaps != nil || strings.Contains(plain.Instructions, `"default" gap`) {
		t.Fatal("non-hybrid author request carried gaps")
	}
	// A hybrid run with no gaps looks like any other run to the author.
	b.Hybrid, b.Report.Gaps = true, nil
	if none := modelRequest(b, TestAuthor, nil); none.TestGaps != nil || strings.Contains(none.Instructions, `"default" gap`) {
		t.Fatal("gap-free hybrid author request carried gap instructions")
	}
}

// rejectionCase is an independent case that inserts node0 and then a node1
// row with a null required quantity, the rejection. key keeps each case's
// actions distinct, so none is excluded as a duplicate.
func rejectionCase(id string, key int) string {
	return fmt.Sprintf(`{"id":%q,"steps":[{"op":"insert","table":"node0","values":{"id":%[2]d}},{"op":"insert","table":"node1","values":{"id":%[2]d,"qty":null,"parent":{"from":"node0","column":"id"}}}]}`, id, key)
}

func withRejections(raw string, n int) string {
	var extra []string
	for i := range n {
		extra = append(extra, rejectionCase(fmt.Sprintf("%sqty_%d", rejectionPrefix, i), i+5))
	}
	return strings.TrimSuffix(raw, "]}") + "," + strings.Join(extra, ",") + "]}"
}

func TestConnectedProposalKeepsRejectionCases(t *testing.T) {
	c, scope, raw := chainProposal(t)
	layout := proposalLayout(c, scope)
	cases, err := decodeProposal(withRejections(raw, 2))
	if err != nil {
		t.Fatal(err)
	}
	split, f := connectProposal(cases, layout)
	if f.Issue != "" || len(split) != 3 || !connected(split[0]) || split[1].ID != rejectionPrefix+"qty_0" {
		t.Fatalf("split %d cases, %+v", len(split), f)
	}
	// The rejection cases freeze as ordinary independent cases beside the
	// connected scenario.
	tests, excluded, err := freeze(split, nil, c, scope)
	if err != nil || len(tests) != 3 || len(excluded) != 0 {
		t.Fatalf("freeze: %v, %d tests, excluded %v", err, len(tests), excluded)
	}
	if !strings.Contains(connectedPrompt(layout), rejectionPrefix) {
		t.Fatal("connected prompt does not offer rejection cases")
	}

	// The limit is separate from the table cases, and enforced.
	many, err := decodeProposal(withRejections(raw, maxRejectionCases+1))
	if err != nil {
		t.Fatal(err)
	}
	if _, f := connectProposal(many, layout); f.Issue != "too_many_rejection_cases" {
		t.Fatalf("rejection limit: %+v", f)
	}
	// A rejection case never stands in for a table case.
	cases[0].ID = rejectionPrefix + "node7"
	if _, f := connectProposal(cases, layout); f.Issue == "" || f.Table != "node7" {
		t.Fatalf("reserved prefix taken as a table case: %+v", f)
	}
}

func TestWireCaseLimit(t *testing.T) {
	one := `{"id":"case_%d","steps":[{"op":"insert","table":"node0","values":{"id":%[1]d}}]}`
	proposal := func(n int) string {
		var cases []string
		for i := range n {
			cases = append(cases, fmt.Sprintf(one, i))
		}
		return `{"cases":[` + strings.Join(cases, ",") + `]}`
	}
	if _, err := decodeProposal(proposal(maxWireCases)); err != nil {
		t.Fatalf("connected-size reply refused: %v", err)
	}
	if _, err := decodeProposal(proposal(maxWireCases + 1)); err == nil {
		t.Fatal("oversized reply decoded")
	}
	// An independent-case proposal is still held to maxCases. A partial
	// scope keeps the chain fixture out of connected mode.
	c, _, _ := chainProposal(t)
	scope := []Operation{Insert, Update}
	b := Bundle{Catalog: c, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mssql"}}
	calls := 0
	_, err := proposeTests(t.Context(), &b, scratchFixtureModel(func(r ModelRequest) (string, error) {
		calls++
		if calls == 2 && (r.TestFeedback == nil || r.TestFeedback.Issue != "case_count_or_shape") {
			t.Errorf("oversized independent proposal not repaired: %+v", r.TestFeedback)
		}
		return proposal(maxCases + 1), nil
	}), 1)
	var failure *RunError
	if calls != 2 || !errors.As(err, &failure) || failure.Code != "case_count_or_shape" {
		t.Fatalf("independent limit: %d calls, %v", calls, err)
	}
}

func TestGapCoverageReviewIsAdvisory(t *testing.T) {
	c, scope, raw := chainProposal(t)
	cases, err := decodeProposal(raw)
	if err != nil {
		t.Fatal(err)
	}
	scenario, f := connectProposal(cases, proposalLayout(c, scope))
	if f.Issue != "" {
		t.Fatal(f)
	}
	reports := chainGaps()
	// Every insert in the fixture supplies qty, and nothing is rejected.
	if got := gapCoverageFinding(scenario, reports); got.Issue != gapCoverageIssue || !reflect.DeepEqual(got.Gaps, []string{"default:node2:qty"}) {
		t.Fatalf("uncovered default: %+v", got)
	}
	// Omitting the column from node2's insert covers the default.
	for i, a := range scenario[0].Steps {
		if a.Table == "node2" && a.Op == Insert {
			delete(scenario[0].Steps[i].Values, "qty")
		}
	}
	if got := gapCoverageFinding(scenario, reports); !reflect.DeepEqual(got.Gaps, []string{"check:node5:ck_node5"}) {
		t.Fatalf("check needs a planned rejection: %+v", got)
	}
	// A case whose final step writes node5 plans the check's rejection.
	scenario = append(scenario, Case{ID: rejectionPrefix + "node5", Steps: []Action{{Op: Insert, Table: "node5", Values: map[string]Value{"id": {Kind: Number, Text: "9"}}}}})
	if got := gapCoverageFinding(scenario, reports); got.Issue != "" {
		t.Fatalf("covered gaps still reported: %+v", got)
	}

	// In proposeTests the finding spends a repair if one is left, and the
	// run goes on with the proposal when none is.
	b := Bundle{Catalog: c, Hybrid: true, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mssql", Gaps: reports}}
	var feedback []*TestFeedback
	author := scratchFixtureModel(func(r ModelRequest) (string, error) {
		feedback = append(feedback, r.TestFeedback)
		return raw, nil
	})
	if _, err := proposeTests(t.Context(), &b, author, 1); err != nil {
		t.Fatal(err)
	}
	if len(feedback) != 2 || feedback[1] == nil || feedback[1].Issue != gapCoverageIssue || feedback[1].Table != "" {
		t.Fatalf("gap repair: %d calls, %+v", len(feedback), feedback)
	}
	b.Report.TestRepairs, b.Report.TestCalls, feedback = nil, 0, nil
	if cases, err := proposeTests(t.Context(), &b, author, 0); err != nil || len(cases) != 1 || len(feedback) != 1 {
		t.Fatalf("uncovered gaps stopped the run: %v", err)
	}
}

func TestHTTPModelSendsTestGapsOnlyToTheAuthor(t *testing.T) {
	gap := TestGap{ID: "default:t:c", Kind: gaps.Default, Table: "t", Column: "c"}
	author := ModelRequest{Role: TestAuthor, MaxOutputTokens: 1024, SourceDescription: "schema", TargetEngine: "postgres",
		RequiredActions: []Operation{Insert}, TestGaps: []TestGap{gap}}
	for _, kind := range []HTTPModelKind{OpenAIResponses, LMStudioChat} {
		m := HTTPModel{options: HTTPModelOptions{Kind: kind}}
		raw, err := m.payload(author)
		if err != nil || !strings.Contains(string(raw), `\"gaps\":[{\"id\":\"default:t:c\"`) {
			t.Fatalf("%s: author payload lacks its gaps: %v", kind, err)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("a refused request reached the provider")
	}))
	defer server.Close()
	model, err := NewHTTPModel(HTTPModelOptions{Kind: OpenAIResponses, Route: ProviderRoute{Endpoint: server.URL, Model: "fixture"}, Key: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	defer model.CloseIdleConnections()
	tooMany := make([]TestGap, maxFragmentGaps+1)
	for name, edit := range map[string]func(*ModelRequest){
		"translator":        func(r *ModelRequest) { r.Role, r.RequiredActions = Translator, nil },
		"hybrid translator": func(r *ModelRequest) { r.Role, r.SourceDescription, r.Gaps = Translator, "", []FragmentGap{{ID: "x"}} },
		"too many":          func(r *ModelRequest) { r.TestGaps = tooMany },
	} {
		bad := author
		edit(&bad)
		var provider *ProviderError
		if _, err := model.Generate(t.Context(), bad); !errors.As(err, &provider) || provider.Kind != ProviderPolicy {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// Review finding: an advisory repair must never cost the run. When the
// replacement fails, the earlier proposal stands.
func TestAdvisoryRepairKeepsTheEarlierProposal(t *testing.T) {
	c, scope, raw := chainProposal(t)
	b := Bundle{Catalog: c, Hybrid: true, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mssql", Gaps: chainGaps()}}
	calls := 0
	cases, err := proposeTests(t.Context(), &b, scratchFixtureModel(func(ModelRequest) (string, error) {
		calls++
		if calls == 1 {
			return raw, nil
		}
		return `{"cases":[]}`, nil
	}), 1)
	if err != nil || calls != 2 || len(cases) != 1 || !connected(cases[0]) {
		t.Fatalf("advisory repair cost the run: %v after %d calls", err, calls)
	}
}

// Review finding: a slip in an optional rejection case never fails the
// connected proposal. An invalid one is dropped; a setup slip goes on to
// the source, where at worst the case is excluded.
func TestRejectionCaseSlipsAreNotFatal(t *testing.T) {
	c, scope, raw := chainProposal(t)
	slip := `{"id":"reject_slip","steps":[{"op":"insert","table":"node0","values":{"id":9}},{"op":"insert","table":"node1","values":{"id":9,"parent":{"from":"node0","column":"id"}}},{"op":"insert","table":"node2","values":{"id":9,"qty":1,"parent":{"from":"node1","column":"id"}}}]}`
	invalid := `{"id":"reject_bad","steps":[{"op":"insert","table":"nowhere","values":{"id":1}}]}`
	reply := strings.TrimSuffix(raw, "]}") + "," + slip + "," + invalid + "]}"
	b := Bundle{Catalog: c, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mssql"}}
	cases, err := proposeTests(t.Context(), &b, scratchFixtureModel(func(ModelRequest) (string, error) { return reply, nil }), 0)
	if err != nil || len(cases) != 2 || cases[1].ID != "reject_slip" {
		t.Fatalf("rejection slip: %v, %d cases", err, len(cases))
	}
	// With a repair left, the slip is reported at its reply position.
	b = Bundle{Catalog: c, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mssql"}}
	var feedback *TestFeedback
	if _, err := proposeTests(t.Context(), &b, scratchFixtureModel(func(r ModelRequest) (string, error) {
		if r.TestFeedback != nil {
			feedback = r.TestFeedback
		}
		return reply, nil
	}), 1); err != nil {
		t.Fatal(err)
	}
	if feedback == nil || feedback.Issue != "missing_required_column_in_setup" || feedback.CasePosition != 9 {
		t.Fatalf("slip feedback %+v", feedback)
	}
}

func TestRejectionLimitAndCheckCoverageShapes(t *testing.T) {
	c, scope, raw := chainProposal(t)
	exactly, err := decodeProposal(withRejections(raw, maxRejectionCases))
	if err != nil {
		t.Fatal(err)
	}
	if split, f := connectProposal(exactly, proposalLayout(c, scope)); f.Issue != "" || len(split) != maxRejectionCases+1 {
		t.Fatalf("exactly the limit refused: %+v", f)
	}
	insert := func(values string) Action {
		return Action{Op: Insert, Table: "t", Values: map[string]Value{"id": {Kind: Number, Text: values}}}
	}
	gap := TestGap{ID: "check:t:ck", Kind: gaps.Check, Table: "t", Check: "ck"}
	// An accepted insert and a separate case that breaks the check.
	if !plansCoverage([]Case{{ID: "ok", Steps: []Action{insert("1")}}, {ID: "bad", Steps: []Action{insert("-1")}}}, gap) {
		t.Fatal("independent accepted write plus rejection reported uncovered")
	}
	// One write alone, or a final delete, plans no rejection.
	if plansCoverage([]Case{{ID: "ok", Steps: []Action{insert("1")}}}, gap) {
		t.Fatal("a single write reported covered")
	}
	del := Action{Op: Delete, Table: "t", Where: map[string]Value{"id": {Kind: Number, Text: "1"}}}
	if plansCoverage([]Case{{ID: "ok", Steps: []Action{insert("1"), del}}}, gap) {
		t.Fatal("a final delete counted as a planned rejection")
	}
}

// Review findings: the connected path keeps the earlier proposal when the
// replacement's scenario fails, and a repeated rejection ID is dropped
// rather than failing freeze.
func TestConnectedFallbackAndRepeatedRejectionIDs(t *testing.T) {
	c, scope, raw := chainProposal(t)
	b := Bundle{Catalog: c, Hybrid: true, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mssql", Gaps: chainGaps()}}
	broken := strings.Replace(raw, `"id":{"from":"node7"`, `"id":{"from":"node1"`, 1)
	calls := 0
	cases, err := proposeTests(t.Context(), &b, scratchFixtureModel(func(ModelRequest) (string, error) {
		calls++
		if calls == 1 {
			return raw, nil
		}
		return broken, nil
	}), 1)
	if err != nil || calls != 2 || len(cases) != 1 || !connected(cases[0]) {
		t.Fatalf("connected fallback: %v after %d calls", err, calls)
	}

	twice := strings.TrimSuffix(raw, "]}") + "," + rejectionCase("reject_same", 5) + "," + rejectionCase("reject_same", 6) + "]}"
	b = Bundle{Catalog: c, Report: Report{Required: scope, SourceEngine: c.Engine, TargetEngine: "mssql"}}
	cases, err = proposeTests(t.Context(), &b, scratchFixtureModel(func(ModelRequest) (string, error) { return twice, nil }), 0)
	if err != nil || len(cases) != 2 {
		t.Fatalf("repeated rejection ID: %v, %d cases", err, len(cases))
	}
	if _, _, err := freeze(cases, nil, c, scope); err != nil {
		t.Fatalf("kept cases do not freeze: %v", err)
	}
}
