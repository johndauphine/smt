//go:build smt_scratch_integration

package migration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

type crmScripted struct {
	requests []ModelRequest
	replies  []string
	role     Role
}

func (m *crmScripted) Generate(_ context.Context, r ModelRequest) (ModelResponse, error) {
	m.requests = append(m.requests, r)
	if len(m.replies) == 0 {
		return ModelResponse{}, errors.New("unexpected extra call")
	}
	content := m.replies[0]
	m.replies = m.replies[1:]
	return ModelResponse{Call: ModelCall{Role: m.role, Model: "fixture", ReportedModel: "fixture", Finish: "completed"}, Content: content, ColumnLists: r.Role == TestAuthor}, nil
}

// These parser probes and observations never reach a real database.
func crmScriptedPair(t *testing.T) (*crmAuto, *crmScripted, string) {
	t.Helper()
	src, spec := crmSource(t, "postgres")
	var statements []string
	for _, tbl := range spec.tables {
		var fields []string
		for _, c := range tbl.columns {
			fields = append(fields, c+" INT")
		}
		statements = append(statements, "CREATE TABLE "+strings.ToLower(tbl.name)+" ("+strings.Join(fields, ", ")+");")
	}
	script := strings.Join(statements, "\n")
	m := &crmScripted{}
	a := &crmAuto{model: m, name: "fixture", dir: t.TempDir(), result: crmDirection{Direction: "postgres_to_mssql", Evidence: map[string]string{}},
		lab: crmLab{cell: QualificationCell{Source: "postgres", Target: "mssql"}, plan: crmPlan{source: src, spec: spec}}}
	return a, m, script
}

// Build a protocol-valid proposal against a minimal scripted catalog. The
// placeholder values exercise binding and freezing without executing writes.
func crmScriptedProposal(spec crmSpec) (string, crmCapture) {
	var cases []string
	var catalog crmCapture
	for _, table := range spec.tables {
		keys := crmPK(table.name)
		var selector []string
		for _, key := range keys {
			selector = append(selector, fmt.Sprintf(`{"column":%q,"value":1}`, key))
		}
		for _, col := range table.columns {
			if slices.Contains(keys, col) {
				continue
			}
			catalog.Tables = append(catalog.Tables, Table{Name: table.name, ColumnFacts: []ColumnFact{{Name: col}}})
			cases = append(cases, fmt.Sprintf(`{"id":%q,"steps":[
				{"op":"insert","table":%[2]q,"values":[{"column":%[3]q,"value":1}]},
				{"op":"update","table":%[2]q,"values":[{"column":%[3]q,"value":2}],"where":[%[4]s]},
				{"op":"update","table":%[2]q,"values":[{"column":%[3]q,"value":null}],"where":[%[4]s]},
				{"op":"delete","table":%[2]q,"where":[%[4]s]}]}`,
				strings.ToLower(table.name), table.name, col, strings.Join(selector, ",")))
			break
		}
	}
	return `{"cases":[` + strings.Join(cases, ",") + `]}`, catalog
}

func crmFakeRun() crmRunEvidence {
	steps := make([]crmStep, crmActionCount)
	for i := range steps {
		steps[i] = crmStep{Table: "companies", Phase: i / 15, Affected: 1, State: crmState{"companies": {"name": "private-row"}}}
	}
	run := crmRunEvidence{Capture: crmCapture{Engine: "postgres"}, Steps: steps}
	prior := steps[crmLastPositiveUpdate].State
	prior["employees"] = map[string]any{"email": "employee@example.com"}
	prior["customers"] = map[string]any{"email": "customer@example.com"}
	for _, p := range crmEmailProbes("postgres") {
		run.EmailChecks = append(run.EmailChecks, crmStep{Table: p.table, Op: Update, Phase: 1,
			Probe: p.label, Rejection: "check:" + p.constraint, Code: "postgres 23514", State: prior})
	}
	return run
}

func TestFullCRMAutomaticCorrection(t *testing.T) {
	a, m, sql := crmScriptedPair(t)
	proposal, catalog := crmScriptedProposal(a.lab.plan.spec)
	if err := a.record("catalog", catalog); err != nil {
		t.Fatal(err)
	}
	m.replies = []string{"malformed", proposal}
	if err := a.freeze(t.Context(), catalog); err != nil || len(m.requests) != 2 ||
		m.requests[1].TestFeedback == nil || a.result.Suite != a.result.AuthorCalls[1] {
		t.Fatal("author repair failed", err)
	}
	pins := map[string]crmPin{a.result.Direction: a.result.Suite}
	m.requests = nil
	rejected := strings.Replace(sql, "id INT", "id INT COLLATE unsupported", 1)
	m.replies = []string{rejected, sql, sql + " ", sql + "  ", sql + "   "}
	reads := 0
	a.observe = func(_ context.Context, l crmLab, target bool, _ *crmCapture) (crmRunEvidence, error) {
		if !target {
			return crmFakeRun(), nil
		}
		reads++
		if l.plan.script == rejected {
			t.Fatal("parser refusal reached scratch")
		}
		switch reads {
		case 1:
			return crmRunEvidence{}, &crmFinding{StageBuild, "statement_rejected", "statement 3 at offset 500 failed (mssql 102)"}
		case 2:
			return crmRunEvidence{}, &crmFinding{StageStructure, "catalog_difference", "employees.full_name: nullability"}
		case 3, 4:
			run := crmFakeRun()
			run.Steps[0].State["companies"]["name"] = "target-row"
			return run, nil
		}
		return crmFakeRun(), nil
	}
	if err := a.qualify(t.Context(), catalog); err != nil {
		t.Fatal(err)
	}
	if a.result.Stop != "suite_matched" || len(m.requests) != 5 || reads != 6 || m.requests[0].Correction != nil {
		t.Fatal("wrong correction or replay count", a.result.Stop, reads)
	}
	for i, stage := range []Stage{StagePolicy, StageBuild, StageStructure, StageBehavior} {
		prior := a.result.Attempts[i]
		feedback := m.requests[i+1].Correction
		if feedback == nil || feedback.Stage != stage || feedback.Detail == "" || feedback.Issue != prior.Issue {
			t.Fatalf("missing correction %d: %+v", i, feedback)
		}
		data, err := os.ReadFile(prior.Pin.Path)
		var saved fullResponse
		if err != nil || json.Unmarshal(data, &saved) != nil || saved.Response.Content != feedback.PreviousScript || sha(string(data)) != prior.Pin.Digest {
			t.Fatal("candidate bytes or pin changed")
		}
		raw, _ := json.Marshal(feedback)
		if strings.Contains(string(raw), "private-row") || strings.Contains(string(raw), "target-row") {
			t.Fatal("raw observations disclosed")
		}
	}
	if !strings.Contains(m.requests[1].Correction.Detail, "Latin1_General_100_BIN2") || !strings.Contains(m.requests[3].Correction.Detail, "null-propagating") || !strings.Contains(m.requests[4].Correction.Detail, "companies.name") {
		t.Fatal("missing actionable diagnostic")
	}
	r, _ := crmSummary("fixture", "", pins, []*crmAuto{a})
	if r.Passed != 1 || r.FirstPass != 0 || r.Matched != crmActionCount {
		t.Fatal("wrong score")
	}
	if r, _ := crmSummary("fixture", "", nil, []*crmAuto{a}); r.Passed != 0 {
		t.Fatal("accepted a suite missing from the frozen manifest")
	}
	replay := a.result.Evidence["target-05-repeat"]
	delete(a.result.Evidence, "target-05-repeat")
	if r, _ := crmSummary("fixture", "", pins, []*crmAuto{a}); r.Passed != 0 {
		t.Fatal("accepted a missing replay")
	}
	a.result.Evidence["target-05-repeat"] = replay
	if err := os.WriteFile(a.result.Attempts[0].Pin.Path, []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if r, selected := crmSummary("fixture", "", pins, []*crmAuto{a}); r.Passed != 0 || len(selected) != 0 || len(r.Directions) != 1 {
		t.Fatal("tampered failed attempt accepted")
	}
}

func TestFullCRMAutomaticStops(t *testing.T) {
	for _, reason := range []string{"repeated_script", "budget_exhausted", "provider", "source", "cleanup", "replay", "replay_cleanup", "incomplete", "cancelled", "cancelled_replay"} {
		t.Run(reason, func(t *testing.T) {
			a, m, sql := crmScriptedPair(t)
			for i := range crmTranslationLimit {
				m.replies = append(m.replies, sql+strings.Repeat(" ", i))
			}
			if reason == "repeated_script" {
				m.replies[1] = sql
			}
			if reason == "provider" {
				m.replies = nil
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reads := 0
			a.observe = func(_ context.Context, _ crmLab, target bool, _ *crmCapture) (crmRunEvidence, error) {
				if !target {
					if reason == "source" {
						return crmRunEvidence{}, &crmFinding{StageBehavior, "source_failed", "unusable reference"}
					}
					return crmFakeRun(), nil
				}
				reads++
				switch reason {
				case "cleanup":
					return crmRunEvidence{}, errors.New("unconfirmed cleanup")
				case "cancelled":
					cancel()
				case "cancelled_replay", "replay_cleanup":
					if reads == 2 {
						if reason == "replay_cleanup" {
							return crmRunEvidence{}, errors.New("unconfirmed cleanup")
						}
						cancel()
					}
					return crmFakeRun(), nil
				case "incomplete":
					return crmRunEvidence{}, nil
				case "replay":
					run := crmFakeRun()
					run.Steps[0].Affected = int64(reads)
					return run, nil
				}
				return crmRunEvidence{}, &crmFinding{StageStructure, "catalog_difference", "companies.settings: default value or generator"}
			}
			err := a.qualify(ctx, crmCapture{})
			count := len(m.requests)
			switch reason {
			case "budget_exhausted":
				if err != nil || count != crmTranslationLimit || a.result.Stop != reason || !strings.Contains(m.requests[1].Correction.Detail, "unprefixed") {
					t.Fatal(reason, err, count)
				}
			case "repeated_script":
				if err != nil || count != 2 || reads != 1 || a.result.Stop != reason {
					t.Fatal(reason, err, reads)
				}
			case "replay_cleanup":
				if err == nil || !strings.Contains(err.Error(), "unconfirmed cleanup") || count != 1 {
					t.Fatal("lost replay cleanup failure", err, count)
				}
			case "cancelled_replay":
				if !errors.Is(err, context.Canceled) || count != 1 || a.result.Stop == "suite_matched" {
					t.Fatal("cancelled replay accepted", err, a.result.Stop)
				}
			case "source":
				if err == nil || count != 0 {
					t.Fatal("source failure reached translator")
				}
			default:
				if err == nil || count != 1 {
					t.Fatal("retried terminal failure", reason, err, count)
				}
			}
			r, chosen := crmSummary("fixture", "", nil, []*crmAuto{a})
			if r.Passed != 0 || len(chosen) > 0 {
				t.Fatal("false autonomous pass")
			}
		})
	}
}

func TestFullCRMAutomaticAuthor(t *testing.T) {
	a, m, _ := crmScriptedPair(t)
	m.replies = slices.Repeat([]string{"malformed response containing private text"}, crmAuthorLimit)
	if a.freeze(t.Context(), crmCapture{}) == nil || len(m.requests) != crmAuthorLimit || a.result.Suite.Digest != "" {
		t.Fatal("bad proposal admitted")
	}
	for i, r := range m.requests {
		if r.Role != TestAuthor || r.Correction != nil || (r.TestFeedback == nil) != (i == 0) {
			t.Fatal("unexpected author request")
		}
		if raw, _ := json.Marshal(r); strings.Contains(string(raw), "private text") {
			t.Fatal("raw provider output leaked")
		}
	}
}

func TestFullCRMAutomaticPhases(t *testing.T) {
	var pairs []*crmAuto
	// Use the same offline fixture in each scheduling slot.
	for _, c := range QualificationMatrix() {
		a, m, sql := crmScriptedPair(t)
		a.result.Direction = c.Source + "_to_" + c.Target
		proposal, catalog := crmScriptedProposal(a.lab.plan.spec)
		if err := a.record("catalog", catalog); err != nil {
			t.Fatal(err)
		}
		m.replies = []string{proposal, sql}
		a.observe = func(context.Context, crmLab, bool, *crmCapture) (crmRunEvidence, error) {
			return crmFakeRun(), nil
		}
		pairs = append(pairs, a)
	}
	runCRMPhase(pairs, func(a *crmAuto) error {
		if a == pairs[0] {
			return fmt.Errorf("invalid proposal")
		}
		_, catalog := crmScriptedProposal(a.lab.plan.spec)
		return a.freeze(t.Context(), catalog)
	})
	pins := make(map[string]crmPin)
	for _, p := range pairs[1:] {
		pins[p.result.Direction] = p.result.Suite
	}
	runCRMPhase(pairs, func(a *crmAuto) error {
		if a == pairs[0] {
			t.Error("failed author retried")
		}
		for _, p := range pairs[1:] {
			if p.result.Suite.Digest == "" {
				t.Error("translator started before freeze barrier")
			}
		}
		_, catalog := crmScriptedProposal(a.lab.plan.spec)
		return a.qualify(t.Context(), catalog)
	})
	r, selected := crmSummary("fixture", "", pins, pairs)
	if len(r.Directions) != 9 || r.Passed != 8 || r.FirstPass != 8 || len(selected) != 8 || r.Matched != 480 {
		t.Fatal("omitted partial direction or false matrix pass")
	}
}

func TestFullCRMAutomaticCancelledTranslation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	steps := translationSteps{
		generate: func(*Correction) (string, error) {
			cancel()
			return "cancelled", nil
		},
		evaluate: func(string) (Attempt, error) {
			t.Fatal("started evaluation after cancellation")
			return Attempt{}, nil
		},
	}
	if err := steps.run(ctx, 1, &Report{}); !errors.Is(err, context.Canceled) {
		t.Fatal("lost cancellation", err)
	}
}

func TestFullCRMAutomaticSharedJournal(t *testing.T) {
	one := acceptanceScratchPair{JournalDir: "/lab/a"}
	one.Options.Inventory.Source.Resource.Database = "shared"
	one.Options.Inventory.Target.Resource.Database = "target"
	two := acceptanceScratchPair{JournalDir: "/lab/b"}
	two.Options.Inventory.Source.Resource.Database = "source"
	two.Options.Inventory.Target.Resource = one.Options.Inventory.Source.Resource
	if consistentLeaseJournals([]acceptanceScratchPair{one, two}) {
		t.Fatal("reused slot could bypass its quarantine")
	}
	two.JournalDir = "/lab/a/"
	if !consistentLeaseJournals([]acceptanceScratchPair{one, two}) {
		t.Fatal("reused slot refused with the same journal")
	}
}

func TestFullCRMAutomaticRoleMismatch(t *testing.T) {
	a, m, _ := crmScriptedPair(t)
	m.role = Translator
	proposal, catalog := crmScriptedProposal(a.lab.plan.spec)
	m.replies = []string{proposal}
	if a.freeze(t.Context(), catalog) == nil || a.result.Suite.Digest != "" || len(m.requests) != 1 {
		t.Fatal("conflicting response role accepted or retried")
	}
}

func TestFullCRMAutomaticEmailCorrection(t *testing.T) {
	a, m, script := crmScriptedPair(t)
	proposal, catalog := crmScriptedProposal(a.lab.plan.spec)
	if err := a.record("catalog", catalog); err != nil {
		t.Fatal(err)
	}
	m.replies = []string{proposal, script, script + " "}
	if err := a.freeze(t.Context(), catalog); err != nil {
		t.Fatal(err)
	}
	frozen := a.result.Suite
	a.observe = func(_ context.Context, l crmLab, target bool, _ *crmCapture) (crmRunEvidence, error) {
		run := crmFakeRun()
		if !target {
			return run, nil
		}
		run.Capture.Engine = "mssql"
		for i := range run.EmailChecks {
			run.EmailChecks[i].Code = "mssql 547"
		}
		if l.plan.script == script {
			// Simulate the old space-only CHECK and an actual readback.
			tab := &run.EmailChecks[1]
			tab.Rejection, tab.Code, tab.Affected = "", "", 1
			tab.State = crmState{"employees": {"email": "a\tb@example.com"}}
		}
		return run, nil
	}
	if err := a.qualify(t.Context(), catalog); err != nil {
		t.Fatal(err)
	}
	if a.result.Suite != frozen || len(m.requests) != 3 || m.requests[0].Role != TestAuthor ||
		m.requests[1].Role != Translator || m.requests[2].Role != Translator || m.requests[1].Correction != nil {
		t.Fatal("expected a single frozen suite and two translations")
	}
	f := m.requests[2].Correction
	if f == nil || f.Issue != "email_check_difference" || f.Stage != StageBehavior || f.PreviousScript != script ||
		!strings.Contains(f.Detail, "horizontal tab") || !strings.Contains(f.Detail, "chk_cust_email") ||
		!strings.Contains(f.Detail, "NCHAR(13)") || strings.Contains(f.Detail, "example.com") || strings.Contains(f.Detail, "private-row") {
		t.Fatal("missing or unsafe email diagnostic")
	}
	pins := map[string]crmPin{a.result.Direction: frozen}
	r, _ := crmSummary("fixture", "", pins, []*crmAuto{a})
	if r.FirstPass != 0 || r.Passed != 1 || r.EmailChecks != 24 || a.result.Evidence["target-01"] == "" || a.result.Evidence["target-02-repeat"] == "" {
		t.Fatal("failed to preserve and correct the weak translation")
	}
	a.result.Attempts[1].EmailChecks--
	if r, _ := crmSummary("fixture", "", pins, []*crmAuto{a}); r.Passed != 0 {
		t.Fatal("accepted a partial set of email checks")
	}
}

func TestFullCRMAutomaticEmailEvidence(t *testing.T) {
	if len(crmEmailProbes("mysql")) != 0 || len(crmEmailProbes("mssql")) != 0 {
		t.Fatal("invented email constraints on a source without them")
	}
	run := crmFakeRun()
	if err := run.complete("postgres"); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*crmRunEvidence){
		func(r *crmRunEvidence) { r.EmailChecks = nil },
		func(r *crmRunEvidence) { r.EmailChecks = r.EmailChecks[:23] },
		func(r *crmRunEvidence) { r.EmailChecks[2] = r.EmailChecks[1] },
		func(r *crmRunEvidence) { r.EmailChecks[13].Rejection = "check:chk_emp_email" },
		func(r *crmRunEvidence) { r.EmailChecks[13].Code = "postgres 23502" },
		func(r *crmRunEvidence) { r.EmailChecks[13].Affected = 1 },
		func(r *crmRunEvidence) { r.EmailChecks[13].State = crmState{"customers": {"email": "changed"}} },
	} {
		other := crmFakeRun()
		mutate(&other)
		var finding *crmFinding
		if err := other.complete("postgres"); err == nil || errors.As(err, &finding) || run.stable(other) {
			t.Fatal("accepted or retried uncertain email evidence", err)
		}
	}
}

func TestFullCRMAutomaticEmailAttribution(t *testing.T) {
	const name = "chk_emp_email"
	table := Table{Name: "employees", Objects: []CatalogObject{{Kind: CheckObject, Name: name}}}
	for _, tc := range []struct {
		engine string
		r      nativeRejection
		want   bool
	}{
		{"postgres", nativeRejection{category: RejectCheck, object: name, detail: "employees"}, true},
		{"postgres", nativeRejection{category: RejectCheck, object: name, detail: "customers"}, false},
		{"mysql", nativeRejection{category: RejectCheck, detail: "Check constraint 'chk_emp_email' is violated."}, true},
		{"mysql", nativeRejection{category: RejectCheck, detail: "Check constraint 'chk_cust_email' is violated."}, false},
		{"mssql", nativeRejection{constraintOnly: true, detail: "conflicted with the CHECK constraint \"chk_emp_email\"."}, true},
		{"mssql", nativeRejection{constraintOnly: true, detail: "conflicted with the FOREIGN KEY constraint \"chk_emp_email\"."}, false},
		{"mssql", nativeRejection{constraintOnly: true, detail: "conflicted with the CHECK constraint \"chk_cust_email\"."}, false},
	} {
		if crmNamedCheck(tc.engine, table, name, tc.r) != tc.want {
			t.Errorf("unexpected attribution for %s %s", tc.engine, tc.r.detail)
		}
	}
}
