package migration

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"
)

func TestStructuredSuiteTransportAndExactValues(t *testing.T) {
	req := ModelRequest{Role: TestAuthor, RequiredActions: []Operation{Insert, Update, Delete}, SourceDescription: "synthetic", MaxOutputTokens: 8192,
		TestFeedback: &TestFeedback{Issue: "missing_direct_positive_write", Table: "tab", Operation: Update}}
	for _, kind := range []HTTPModelKind{OpenAIResponses, LMStudioChat} {
		m := HTTPModel{options: HTTPModelOptions{Kind: kind}}
		raw, err := m.payload(req)
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		var format map[string]any
		if kind == OpenAIResponses {
			format = body["text"].(map[string]any)["format"].(map[string]any)
		} else {
			format = body["response_format"].(map[string]any)["json_schema"].(map[string]any)
		}
		if format["strict"] != true || format["schema"].(map[string]any)["additionalProperties"] != false || !strings.Contains(string(raw), "proposal_feedback") {
			t.Fatalf("%s lost structured feedback", kind)
		}
		ddl := req
		ddl.Role, ddl.TestFeedback = Translator, nil
		out, err := m.payload(ddl)
		if err != nil || strings.Contains(string(out), "json_schema") || strings.Contains(string(out), "proposal_feedback") {
			t.Fatalf("DDL role leaked schema or feedback: %v", err)
		}
	}
	const wire = `{"cases":[{"id":"exact","steps":[{"op":"insert","table":"a","values":[]},{"op":"update","table":"a","values":[{"column":"price","value":1.2300},{"column":"memo","value":null}],"where":[{"column":"id","value":{"from":"a","column":"id"}}]}]}]}`
	cases, err := decodeTestProposal(wire, true)
	if err != nil {
		t.Fatal(err)
	}
	steps := cases[0].Steps
	if steps[0].Values == nil || steps[1].Values["price"].Text != "1.2300" || steps[1].Values["memo"].Kind != Null || steps[1].Where["id"].Kind != Reference {
		t.Fatalf("changed terms: %+v", steps)
	}
	for _, bad := range []string{
		strings.Replace(wire, "memo", "price", 1),
		strings.Replace(wire, `"value":null`, `"expected":null`, 1),
		strings.Replace(wire, `"value":null`, `"value":1,"value":null`, 1),
		strings.Replace(wire, `"value":null`, `"value":1e5`, 1),
		strings.Replace(wire, `"values":[]`, `"values":{}`, 1),
	} {
		if _, err := decodeTestProposal(bad, true); err == nil {
			t.Fatalf("accepted invalid field list %s", bad)
		}
	}
}

func TestProposalRepairsIsolatedAndBounded(t *testing.T) {
	b := Bundle{Catalog: matrixCatalog("mssql", "fixture", true), Report: Report{SourceEngine: "mssql", TargetEngine: "postgres", Required: []Operation{Insert, Update, Delete}, MaxOutputTokens: 8192}}
	broken := `{"cases":[{"id":"bad","steps":[{"op":"insert","table":"route","values":{"routeid":41}},{"op":"delete","table":"route","where":{"routeid":41}}]}]}`
	calls := 0
	author := scratchFixtureModel(func(r ModelRequest) (string, error) {
		calls++
		if r.Correction != nil || r.Role != TestAuthor || len(r.TargetNames) != 0 || r.TargetProfile.Engine != "" {
			t.Fatal("cross-role leak")
		}
		switch calls {
		case 1:
			if r.TestFeedback != nil {
				t.Fatal("unexpected initial feedback")
			}
			return "private malformed response", nil
		case 2:
			if r.TestFeedback == nil || r.TestFeedback.Issue != "invalid_json" {
				t.Fatal("missing protocol feedback")
			}
			r.TestFeedback.Issue = "overwrite"
			return broken, nil
		default:
			f := r.TestFeedback
			if f == nil || f.Issue != "generated_identity_in_setup" || f.Column != "routeid" || f.Step != 1 || f.CasePosition != 1 {
				t.Fatalf("bad catalog feedback: %+v", f)
			}
			return matrixProbes, nil
		}
	})
	cases, err := proposeTests(t.Context(), &b, author, 2)
	if err != nil || len(cases) != 9 || b.Report.TestCalls != 3 || b.Report.TestRepairs[0].Issue != "invalid_json" {
		t.Fatalf("proposal repair failed: %v", err)
	}
	if issue := reviewProposal(cases, b.Catalog, b.Report.Required); issue.Issue != "" {
		t.Fatalf("valid rejection mistaken for setup: %+v", issue)
	}
	if issue := reviewProposal(cases[:1], b.Catalog, b.Report.Required); issue.Issue != "missing_direct_positive_write" || issue.Table != "stop" || issue.Operation != Insert {
		t.Fatalf("missing direct write undetected: %+v", issue)
	}
	for _, limit := range []int{0, 1, 2} {
		copy := Bundle{Catalog: b.Catalog}
		_, err := proposeTests(t.Context(), &copy, scratchFixtureModel(func(ModelRequest) (string, error) { return "bad json", nil }), limit)
		if err == nil || copy.Report.TestCalls != limit+1 {
			t.Fatalf("invalid repair cap %d", limit)
		}
	}
	stopped := Bundle{Catalog: b.Catalog}
	_, err = proposeTests(t.Context(), &stopped, scratchFixtureModel(func(ModelRequest) (string, error) { return "", errors.New("private fault") }), 2)
	if err == nil || stopped.Report.TestCalls != 1 || strings.Contains(err.Error(), "private") {
		t.Fatal("retried or leaked provider fault")
	}
}

func TestProposalOmittedRequiredColumn(t *testing.T) {
	c := matrixCatalog("mssql", "fixture", true)
	ops := []Operation{Insert}
	parent := Action{Op: Insert, Table: "route", Values: map[string]Value{}}
	child := Action{Op: Insert, Table: "stop", Values: map[string]Value{
		"routeid":     {Kind: Reference, From: "route", Column: "routeid"},
		"routeactive": {Kind: Reference, From: "route", Column: "isactive"},
	}}
	cases := []Case{{ID: "setup", Steps: []Action{parent, child, parent}}}
	want := TestFeedback{Issue: "missing_required_column_in_setup", CasePosition: 1, Step: 2, Table: "stop", Column: "stopno", Operation: Insert}
	if got := reviewProposal(cases, c, ops); !reflect.DeepEqual(got, want) {
		t.Fatalf("setup omission was not identified: %+v", got)
	}
	// A final omission can be an intentional rejection. Keep it, but
	// require another planned positive insert on that table.
	cases[0].Steps = cases[0].Steps[:2]
	if got := reviewProposal(cases, c, ops); got.Issue != "missing_direct_positive_write" || got.Table != "stop" {
		t.Fatalf("rejection counted as planned coverage: %+v", got)
	}
	positive := cloneCase(cases[0])
	positive.ID = "positive"
	positive.Steps[1].Values["stopno"] = Value{Kind: Number, Text: "1"}
	cases = append(cases, positive)
	if got := reviewProposal(cases, c, ops); got.Issue != "" {
		t.Fatalf("valid default, identity, nullable or final rejection omitted: %+v", got)
	}
}

func TestNativeCorrectionsHaveSafeActionableDetails(t *testing.T) {
	c := matrixCatalog("mysql", "fixture", false)
	profile := EngineProfile{Engine: "mysql", Version: c.Profile.Version}
	names, err := FreezeNames(c, profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	a := Attempt{Stage: StagePolicy, Issue: "script_refused", Script: "CREATE TABLE route (routeid BIGINT NOT NULL, isactive SMALLINT NOT NULL, CONSTRAINT hidden_unbound PRIMARY KEY (routeid));"}
	detail := correctionDetail(&nativeScratch{}, a, c, names)
	if !strings.Contains(detail, "constraint") || !strings.Contains(detail, "byte") || !strings.Contains(detail, "statement 1") || strings.Contains(detail, "hidden_unbound") {
		t.Fatalf("wrong parser detail %q", detail)
	}
	changed := cloneCatalog(c)
	changed.Tables[0].ColumnFacts[1].Nullable = true
	build, err := compareScratchCatalog(c, changed, names, false, nil)
	if err != nil || build.Fidelity != FidelityDifference || !strings.Contains(build.Detail, "isactive") || !strings.Contains(build.Detail, "nullable expected false, observed true") {
		t.Fatalf("unhelpful readback %+v %v", build, err)
	}
	if got := correctionDetail(DraftValidator{}, Attempt{Stage: StageStructure, Build: Build{Detail: "untrusted metadata"}}, c, names); got != "" {
		t.Fatal("untrusted feedback escaped")
	}
	if code := schemaRejectionCode("mysql", &gomysql.MySQLError{Number: 1064, Message: "private driver detail"}); code != "1064" {
		t.Fatalf("unsafe rejection code: %s", code)
	}
}
