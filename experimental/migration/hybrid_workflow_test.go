package migration

// Hermetic end-to-end tests for the hybrid workflow (phase 3, milestone 3
// of docs/hybrid-ai-migration-plan.md). A scripted translator answers the
// fragment protocol; the native scratch factory runs against the fake
// database of scratch_factory_test.go. They cover a good fragment, a
// refused fragment, a wrong fragment that is then corrected, no-regression
// selection, a schema with no gaps, model-free replay, and the protocol's
// wire format.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/johndauphine/smt/internal/ddl/fragment"
	"github.com/johndauphine/smt/internal/ddl/gaps"
)

// scriptedTranslator answers each hybrid request from its script in turn
// and keeps every request it received.
type scriptedTranslator struct {
	t        *testing.T
	replies  []func(ModelRequest) map[string]string
	requests []ModelRequest
}

func (m *scriptedTranslator) Generate(_ context.Context, r ModelRequest) (ModelResponse, error) {
	m.requests = append(m.requests, r)
	if r.Role != Translator || len(m.requests) > len(m.replies) {
		m.t.Fatalf("unexpected translator call %d", len(m.requests))
	}
	fills := m.replies[len(m.requests)-1](r)
	var reply struct {
		Fragments []map[string]string `json:"fragments"`
	}
	for _, g := range r.Gaps {
		if fill, ok := fills[g.ID]; ok {
			reply.Fragments = append(reply.Fragments, map[string]string{"id": g.ID, "sql": fill})
		}
	}
	raw, _ := json.Marshal(reply)
	return ModelResponse{Content: string(raw)}, nil
}

// byKind answers every requested gap with the fill for its kind.
func byKind(check, def string) func(ModelRequest) map[string]string {
	return func(r ModelRequest) map[string]string {
		fills := map[string]string{}
		for _, g := range r.Gaps {
			fills[g.ID] = def
			if g.Kind == gaps.Check {
				fills[g.ID] = check
			}
		}
		return fills
	}
}

// hybridPlan runs PlanHybrid from mssql to postgres on the native fixture
// with the given catalog on both fake databases.
func hybridPlan(t *testing.T, catalog func(engine, namespace string) Catalog, translator Model, prepare func(target *fakeScratchDB)) (Result, error, *fakeScratchDB) {
	t.Helper()
	result, err, targetDB, _ := hybridPlanWithAuthor(t, catalog, translator, prepare)
	return result, err, targetDB
}

// hybridPlanWithAuthor is hybridPlan that also returns the catalog
// description the test author received.
func hybridPlanWithAuthor(t *testing.T, catalog func(engine, namespace string) Catalog, translator Model, prepare func(target *fakeScratchDB)) (Result, error, *fakeScratchDB, string) {
	t.Helper()
	return hybridPlanAuthoredBy(t, catalog, translator, prepare, func(int, *fakeScratchDB) string { return nativeRoutesCases })
}

// hybridPlanAuthoredBy is hybridPlanWithAuthor with the test author's
// reply chosen per call, counted from one, with the source database at
// hand. A test that makes the source's cleanup fail keeps its tables.
func hybridPlanAuthoredBy(t *testing.T, catalog func(engine, namespace string) Catalog, translator Model, prepare func(target *fakeScratchDB), reply func(call int, source *fakeScratchDB) string) (Result, error, *fakeScratchDB, string) {
	t.Helper()
	var description string
	calls := 0
	factory, sourceDB, targetDB, _ := scratchFixture(t, "mssql", "postgres", false)
	sourceDB.catalog = catalog("mssql", sourceDB.trust.Namespace)
	targetDB.catalog = catalog("postgres", targetDB.trust.Namespace)
	if prepare != nil {
		prepare(targetDB)
	}
	result, err := PlanHybrid(t.Context(), Request{RunID: "hybrid_plan", SourceEngine: "mssql", TargetEngine: "postgres",
		TargetProfile: EngineProfile{Engine: "postgres", Version: fixtureVersion("postgres")},
		Scope:         Scope{Required: []Operation{Insert}}},
		Dependencies{
			Translator: translator,
			TestAuthor: scratchFixtureModel(func(r ModelRequest) (string, error) {
				description = r.SourceDescription
				calls++
				return reply(calls, sourceDB), nil
			}),
			Source: scratchFixtureCatalog{catalog("mssql", "carrier")}, Scratch: factory, Artifacts: &MemoryArtifacts{},
		})
	if !sourceDB.failDrop && (sourceDB.lock || len(sourceDB.created) != 0) {
		t.Fatalf("source scratch was not released: %+v", sourceDB.created)
	}
	return result, err, targetDB, description
}

func hybridRoutesCatalog(engine, namespace string) Catalog {
	return hybridRoutes(engine, namespace, false)
}

// The full correction path: a refused fragment, then a fragment the
// target rejects, then a good one. Each correction names only the failing
// gap, the other fill carries forward, and the run is capped at incomplete
// because the gap gates do not exist yet.
func TestPlanHybridCorrectsFragmentsByGap(t *testing.T) {
	const hostile, rejected = "stopno > 0; DROP TABLE x", "abs(stopno) > 99"
	translator := &scriptedTranslator{t: t, replies: []func(ModelRequest) map[string]string{
		byKind(hostile, routesDefault),
		byKind(rejected, ""),
		byKind(routesCheck, ""),
	}}
	result, err, targetDB := hybridPlan(t, hybridRoutesCatalog, translator, func(d *fakeScratchDB) {
		d.rejectAlter, d.rejectContaining = &pgconn.PgError{Code: "42883"}, rejected
	})
	b, r := result.Bundle, result.Bundle.Report
	if err != nil || r.Selected == nil || *r.Selected != 2 || len(r.Attempts) != 3 || r.DDLCalls != 3 {
		t.Fatalf("plan: %v, stop %s, %d attempts, %d calls", err, r.Stop, len(r.Attempts), r.DDLCalls)
	}
	if r.Outcome != Incomplete || r.Stop != "suite_matched" || !b.Hybrid || b.Renderer == nil || b.Version != BundleVersion {
		t.Fatalf("outcome %s, stop %s, hybrid %t", r.Outcome, r.Stop, b.Hybrid)
	}
	// The default is exercised and matched. Nothing in the suite is
	// rejected by the check, so it stays unverified and caps the outcome.
	// It earned the run's one repair, which named only its ID.
	status := map[gaps.Kind]GapReport{}
	for _, g := range r.Gaps {
		status[g.Kind] = g
	}
	if len(r.Gaps) != 2 || status[gaps.Default].Status != gapVerified || status[gaps.Check].Reason != gapNotExercised {
		t.Fatalf("gaps = %+v", r.Gaps)
	}
	if len(r.TestRepairs) != 1 || r.TestRepairs[0].Issue != gapCoverageUnconfirmed || !slices.Equal(r.TestRepairs[0].Gaps, []string{status[gaps.Check].ID}) ||
		r.TestCalls != 2 {
		t.Fatalf("gap repair: %+v, %d author calls", r.TestRepairs, r.TestCalls)
	}
	// The author sent the same suite again, which covers no more gaps, so
	// the run kept the first one and discarded the replacement.
	if !slices.Equal(r.DiscardedSuites, []DiscardedSuite{{r.SuiteSHA, gapRepairNotBetter}}) {
		t.Fatalf("discarded %+v", r.DiscardedSuites)
	}
	var check, def string
	for _, g := range r.Gaps {
		if g.Kind == gaps.Check {
			check = g.ID
		} else {
			def = g.ID
		}
	}

	// Attempt 1: the grammar refused the check; nothing ran.
	first := r.Attempts[0]
	if first.Issue != "fragment_refused" || !slices.Equal(first.Refusals, []GapRefusal{{check, fragment.CodeSeparator}}) || first.Script != "" {
		t.Fatalf("first attempt = %+v", first)
	}
	if slices.ContainsFunc(targetDB.ddl, func(sql string) bool { return strings.Contains(sql, hostile) }) {
		t.Fatal("a refused fragment reached the database")
	}
	// Attempt 2: the target rejected the statement holding the check.
	if second := r.Attempts[1]; second.Stage != StageBuild || second.Fills[check] != rejected || second.Fills[def] != routesDefault {
		t.Fatalf("second attempt = stage %s, fills %v", second.Stage, second.Fills)
	}
	// Attempt 3 carried the default forward and matched the suite.
	selected := r.Attempts[2]
	if !maps.Equal(selected.Fills, map[string]string{check: routesCheck, def: routesDefault}) || len(selected.Provenance) != 2 {
		t.Fatalf("selected fills %v, provenance %v", selected.Fills, selected.Provenance)
	}

	// The requests: every gap first, then only the failing one, with the
	// reason; never a schema description or whole-script instructions.
	reqs := translator.requests
	if len(reqs[0].Gaps) != 2 || reqs[0].Correction != nil || reqs[0].SourceDescription != "" || !strings.HasPrefix(reqs[0].Instructions, hybridInstructions) {
		t.Fatalf("first request = %+v", reqs[0])
	}
	for _, g := range reqs[0].Gaps {
		switch g.Kind {
		case gaps.Default:
			if g.Column == nil || g.Column.TargetType == "" || g.Column.SourceType == "" || len(g.Columns) != 0 || g.SourceExpression != routesDefault {
				t.Errorf("default gap request = %+v", g)
			}
		case gaps.Check:
			if g.Column != nil || len(g.Columns) != 3 || !slices.ContainsFunc(g.Columns, func(c FragmentColumn) bool { return c.Name == "stopno" && c.TargetType != "" }) {
				t.Errorf("check gap request = %+v", g)
			}
		}
	}
	refusal := reqs[1].Correction
	if len(reqs[1].Gaps) != 1 || reqs[1].Gaps[0].ID != check || refusal == nil || !slices.Equal(refusal.Gaps, []string{check}) ||
		refusal.Issue != "fragment_refused" || refusal.PreviousFills[check] != hostile || len(refusal.Refusals) != 1 {
		t.Fatalf("refusal correction = %+v", refusal)
	}
	build := reqs[2].Correction
	if len(reqs[2].Gaps) != 1 || build == nil || build.Stage != StageBuild || !slices.Equal(build.Gaps, []string{check}) ||
		build.PreviousFills[check] != rejected || build.PreviousScript != "" {
		t.Fatalf("build correction = %+v", build)
	}

	// The evidence names every gap and its status.
	markdown := string(evidenceMarkdown(b))
	if !strings.Contains(markdown, "## Gaps") || !strings.Contains(markdown, gapNotExercised) || !strings.Contains(markdown, "2 gap sites") {
		t.Fatalf("evidence does not report the gaps:\n%s", markdown)
	}

	// Replay needs no model: it renders the selected attempt again from the
	// saved catalog and fills, and runs the same bytes.
	replay := func(b Bundle, digest string) (Result, error) {
		fresh, sourceDB, targetDB, _ := scratchFixture(t, "mssql", "postgres", false)
		sourceDB.catalog = hybridRoutesCatalog("mssql", sourceDB.trust.Namespace)
		targetDB.catalog = hybridRoutesCatalog("postgres", targetDB.trust.Namespace)
		out, err := Replay(t.Context(), "hybrid_replay", b, digest, ReplayDependencies{Scratch: fresh, Artifacts: &MemoryArtifacts{}})
		if err != nil && len(targetDB.ddl) != 0 {
			t.Errorf("refused replay executed target DDL: %v", targetDB.ddl)
		}
		return out, err
	}
	replayed, err := replay(result.Bundle, result.Digest)
	if err != nil || replayed.Bundle.Report.Outcome != Incomplete || replayed.Bundle.Report.DDLCalls != 0 || !replayed.Bundle.Hybrid {
		t.Fatalf("replay: %v, outcome %s", err, replayed.Bundle.Report.Outcome)
	}

	clone := func(edit func(*Bundle)) (Bundle, string) {
		raw, _ := json.Marshal(result.Bundle)
		var b Bundle
		if err := json.Unmarshal(raw, &b); err != nil {
			t.Fatal(err)
		}
		edit(&b)
		raw, _ = json.Marshal(b)
		return b, sha(string(raw))
	}
	editFill := func(fill string) func(*Bundle) {
		return func(b *Bundle) {
			b.Report.Attempts[*b.Report.Selected].Fills[check] = fill
			b.Report.Replay.Fills[check] = fill
		}
	}
	tampered := map[string]struct {
		edit func(*Bundle)
		code string
	}{
		"edited fill":      {editFill("abs(stopno) > 1"), "hybrid_program_changed"},
		"refused fill":     {editFill(hostile), "hybrid_program_changed"},
		"gap list dropped": {func(b *Bundle) { b.Report.Gaps = nil }, "bundle_evidence_invalid"},
		"provenance moved": {func(b *Bundle) {
			b.Report.Attempts[*b.Report.Selected].Provenance[0].Offset++
			b.Report.Replay.Provenance[0].Offset++
		}, "hybrid_program_changed"},
		"gap marked verified": {func(b *Bundle) {
			for i, g := range b.Report.Gaps {
				if g.Status != gapVerified {
					b.Report.Gaps[i].Status, b.Report.Gaps[i].Reason = gapVerified, ""
				}
			}
		}, "bundle_evidence_invalid"},
		"gap reason changed": {func(b *Bundle) {
			for i, g := range b.Report.Gaps {
				if g.Status != gapVerified {
					b.Report.Gaps[i].Reason = gapInsensitive
				}
			}
		}, "bundle_evidence_invalid"},
		"hybrid flag dropped": {func(b *Bundle) { b.Hybrid = false }, "bundle_evidence_invalid"},
		"previous version":    {func(b *Bundle) { b.Version = previousBundleVersion }, "bundle_evidence_invalid"},
	}
	for name, tc := range tampered {
		b, digest := clone(tc.edit)
		_, err := replay(b, digest)
		var runErr *RunError
		if !errors.As(err, &runErr) || runErr.Code != tc.code {
			t.Errorf("%s: replay error %v, want %s", name, err, tc.code)
		}
	}
}

// A schema with no gaps is SMT's program alone: no translator call, and
// the suite's verdict is not capped.
func TestPlanHybridWithoutGapsMakesNoTranslatorCall(t *testing.T) {
	translator := &scriptedTranslator{t: t}
	closed := func(engine, namespace string) Catalog { return syntheticRoutes(engine, namespace, false) }
	result, err, _ := hybridPlan(t, closed, translator, nil)
	r := result.Bundle.Report
	if err != nil || r.DDLCalls != 0 || len(translator.requests) != 0 || len(r.Gaps) != 0 || r.Outcome != VerifiedForSuite || !result.Bundle.Hybrid {
		t.Fatalf("plan: %v, outcome %s, %d calls, %d gaps", err, r.Outcome, r.DDLCalls, len(r.Gaps))
	}
	fresh, _, _, _ := scratchFixture(t, "mssql", "postgres", false)
	if out, err := Replay(t.Context(), "hybrid_closed_replay", result.Bundle, result.Digest, ReplayDependencies{Scratch: fresh, Artifacts: &MemoryArtifacts{}}); err != nil || out.Bundle.Report.Outcome != VerifiedForSuite {
		t.Fatalf("replay: %v", err)
	}
}

func TestPlanHybridStopsOnAnInvalidReply(t *testing.T) {
	translator := &scriptedTranslator{t: t, replies: []func(ModelRequest) map[string]string{
		func(r ModelRequest) map[string]string { return map[string]string{r.Gaps[0].ID: routesCheck} }, // one gap missing
	}}
	result, err, targetDB := hybridPlan(t, hybridRoutesCatalog, translator, nil)
	r := result.Bundle.Report
	if err != nil || r.Stop != "fragment_reply_invalid" || r.Selected != nil || r.Outcome != Blocked || len(targetDB.ddl) != 0 {
		t.Fatalf("plan: %v, stop %s, outcome %s", err, r.Stop, r.Outcome)
	}
}

func TestPlanHybridPreconditions(t *testing.T) {
	translator := &scriptedTranslator{t: t}
	test := scratchFixtureModel(func(ModelRequest) (string, error) { return nativeRoutesCases, nil })
	base := Request{RunID: "hybrid_pre", SourceEngine: "mssql", TargetEngine: "postgres",
		TargetProfile: EngineProfile{Engine: "postgres", Version: fixtureVersion("postgres")}}
	cases := map[string]struct {
		edit    func(*Request, *Dependencies)
		catalog Catalog
		code    string
	}{
		"draft":      {func(r *Request, _ *Dependencies) { r.Draft = true }, hybridRoutesCatalog("mssql", "carrier"), "hybrid_requires_rehearsal"},
		"source DDL": {func(r *Request, _ *Dependencies) { r.SourceDDL = "CREATE TABLE t (id int)" }, hybridRoutesCatalog("mssql", "carrier"), "hybrid_source_ddl_unavailable"},
		"target overrides": {func(r *Request, _ *Dependencies) {
			r.TargetOverrides = []NameBinding{{Kind: "table", Table: "route", Logical: "route", Physical: "elsewhere"}}
		}, hybridRoutesCatalog("mssql", "carrier"), "hybrid_forbids_target_overrides"},
		"simulated scratch": {func(_ *Request, d *Dependencies) { d.Scratch = DraftValidator{} }, hybridRoutesCatalog("mssql", "carrier"), "hybrid_program_requires_native_scratch"},
		"outside the scope": {nil, func() Catalog {
			c := hybridRoutesCatalog("mssql", "carrier")
			for i := range c.Tables {
				for j := range c.Tables[i].Objects {
					if c.Tables[i].Objects[j].Kind == CheckObject {
						c.Tables[i].Objects[j].Definition = routesCheck + " -- note"
					}
				}
			}
			c.Description = describeCatalog(c)
			return c
		}(), "catalog_outside_hybrid_scope"},
	}
	for name, tc := range cases {
		factory, _, targetDB, _ := scratchFixture(t, "mssql", "postgres", false)
		req := base
		deps := Dependencies{Translator: translator, TestAuthor: test, Source: scratchFixtureCatalog{tc.catalog}, Scratch: factory, Artifacts: &MemoryArtifacts{}}
		if tc.edit != nil {
			tc.edit(&req, &deps)
		}
		result, err := PlanHybrid(t.Context(), req, deps)
		var runErr *RunError
		if !errors.As(err, &runErr) || runErr.Code != tc.code || !result.Bundle.Hybrid || len(targetDB.ddl) != 0 {
			t.Errorf("%s: err %v, want %s", name, err, tc.code)
		}
	}
	if len(translator.requests) != 0 {
		t.Fatal("a refused run called the translator")
	}
}

// The loop itself, with stub steps: a later attempt that does not improve
// on the selection never replaces it, and an identical program stops the
// run.
func TestHybridStepsKeepTheBestAttempt(t *testing.T) {
	verdicts := [][]Verdict{{MatchedAcceptance, LostValidWrite}, {LostValidWrite, MatchedAcceptance}}
	r := &Report{RunID: "loop"}
	var asked [][]string
	steps := hybridSteps{
		generate: func(requested []string, _ *Correction) (map[string]string, error) {
			asked = append(asked, slices.Clone(requested))
			return map[string]string{"g": "fill" + string(rune('0'+len(asked)%2))}, nil
		},
		compose: func(fills map[string]string) (deterministicProgram, []GapRefusal, error) {
			return deterministicProgram{statements: []programStatement{{sql: fills["g"]}}, hybrid: true, fills: fills}, nil, nil
		},
		evaluate: func(p deterministicProgram) (Attempt, error) {
			a := Attempt{Script: p.script(), ScriptSHA: sha(p.script()), Stage: StageBehavior, Build: Build{Fidelity: FidelityPass}, Fills: p.fills}
			for i, v := range verdicts[(len(r.Attempts))%2] {
				a.Cases = append(a.Cases, CaseResult{ID: string(rune('a' + i)), Verdict: v})
			}
			return a, nil
		},
		decide: func(a Attempt) (bool, *Correction) {
			selectAttempt(r, a)
			return false, &Correction{Gaps: []string{"g"}}
		},
	}
	if err := steps.run(t.Context(), 5, []string{"g"}, r); err != nil {
		t.Fatal(err)
	}
	if r.Selected == nil || *r.Selected != 0 || r.Stop != "repeated_script" || len(r.Attempts) != 3 {
		t.Fatalf("selected %v, stop %s, %d attempts", r.Selected, r.Stop, len(r.Attempts))
	}
}

func TestParseFragmentReply(t *testing.T) {
	requested := []string{"a", "b"}
	good := `{"fragments":[{"id":"a","sql":"1"},{"id":"b","sql":"x > 0"}]}`
	if fills, err := parseFragmentReply(good, requested); err != nil || fills["b"] != "x > 0" {
		t.Fatalf("good reply: %v", err)
	}
	for name, reply := range map[string]string{
		"missing gap":   `{"fragments":[{"id":"a","sql":"1"}]}`,
		"unknown gap":   `{"fragments":[{"id":"a","sql":"1"},{"id":"c","sql":"1"}]}`,
		"repeated gap":  `{"fragments":[{"id":"a","sql":"1"},{"id":"a","sql":"2"}]}`,
		"empty sql":     `{"fragments":[{"id":"a","sql":""},{"id":"b","sql":"1"}]}`,
		"extra field":   `{"fragments":[{"id":"a","sql":"1","note":"x"},{"id":"b","sql":"1"}]}`,
		"trailing text": good + ` {}`,
		"fenced":        "```json\n" + good + "\n```",
		"too long":      `{"fragments":[{"id":"a","sql":"` + strings.Repeat("1", fragment.MaxBytes+1) + `"},{"id":"b","sql":"1"}]}`,
	} {
		if _, err := parseFragmentReply(reply, requested); !errors.Is(err, errFragmentReply) {
			t.Errorf("%s accepted", name)
		}
	}
}

// The wire format: a hybrid request carries only its gaps, under a strict
// schema whose ids are exactly the requested gap IDs, on both transports.
func TestHybridPayload(t *testing.T) {
	req := ModelRequest{Role: Translator, MaxOutputTokens: 1024, TargetEngine: "postgres", SourceDescription: "must not be sent",
		TargetNames: []NameBinding{{Kind: "table", Table: "t", Logical: "t", Physical: "hidden_name"}},
		Gaps:        []FragmentGap{{ID: "check:t:ck", Kind: gaps.Check, Table: "t", Site: "ck", SourceExpression: "abs(x) > 0"}},
		Correction:  &Correction{Gaps: []string{"check:t:ck"}, Refusals: []GapRefusal{{"check:t:ck", fragment.CodeSeparator}}}}
	for _, kind := range []HTTPModelKind{OpenAIResponses, LMStudioChat} {
		m := HTTPModel{options: HTTPModelOptions{Kind: kind}}
		raw, err := m.payload(req)
		if err != nil {
			t.Fatal(err)
		}
		text := string(raw)
		// The encoder escapes ">", which a model decodes as usual.
		if strings.Contains(text, "must not be sent") || strings.Contains(text, "hidden_name") || !strings.Contains(text, `abs(x) \\u003e 0`) ||
			!strings.Contains(text, string(fragment.CodeSeparator)) {
			t.Fatalf("%s: hybrid payload content is wrong", kind)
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
		schema := format["schema"].(map[string]any)
		items := schema["properties"].(map[string]any)["fragments"].(map[string]any)["items"].(map[string]any)
		ids := items["properties"].(map[string]any)["id"].(map[string]any)["enum"].([]any)
		fragments := schema["properties"].(map[string]any)["fragments"].(map[string]any)
		if fragments["minItems"] != float64(1) || fragments["maxItems"] != float64(1) {
			t.Fatalf("%s: fragment count is not pinned: %v", kind, fragments)
		}
		if format["name"] != "smt_fragments" || format["strict"] != true || len(ids) != 1 || ids[0] != "check:t:ck" {
			t.Fatalf("%s: schema = %v", kind, format)
		}
	}
}

// A correction after a fully accepted reply keeps the other gaps' fills:
// the target rejects the check, and the next request names only it.
func TestPlanHybridCarriesFillsAfterARejection(t *testing.T) {
	const rejected = "abs(stopno) > 99"
	translator := &scriptedTranslator{t: t, replies: []func(ModelRequest) map[string]string{
		byKind(rejected, routesDefault),
		byKind(routesCheck, ""),
	}}
	result, err, _, description := hybridPlanWithAuthor(t, hybridRoutesCatalog, translator, func(d *fakeScratchDB) {
		d.rejectAlter, d.rejectContaining = &pgconn.PgError{Code: "42883"}, rejected
	})
	r := result.Bundle.Report
	if err != nil || r.Selected == nil || *r.Selected != 1 || len(r.Attempts) != 2 || r.Attempts[0].Build.Statement == 0 {
		t.Fatalf("plan: %v, stop %s, %d attempts", err, r.Stop, len(r.Attempts))
	}
	if second := translator.requests[1]; len(second.Gaps) != 1 || second.Gaps[0].Kind != gaps.Check {
		t.Fatalf("second request asked for %d gaps", len(second.Gaps))
	}
	var def string
	for _, g := range r.Gaps {
		if g.Kind == gaps.Default {
			def = g.ID
		}
	}
	if fills := r.Attempts[1].Fills; len(fills) != 2 || fills[def] != routesDefault {
		t.Fatalf("the default did not carry forward: %v", fills)
	}
	// The test author saw the admitted expressions as written.
	if !strings.Contains(description, "abs(stopno)") || !strings.Contains(description, "abs(1)") {
		t.Fatalf("test author description lacks the admitted expressions: %s", description)
	}
}

// correctedGaps names the gaps in a rejected statement, the gaps on a
// failing step's table, and none for a structural difference.
func TestCorrectedGaps(t *testing.T) {
	program := []ProgramGap{{Gap: gaps.Gap{ID: "c", Kind: gaps.Check, Table: "stop"}}, {Gap: gaps.Gap{ID: "d", Kind: gaps.Default, Table: "route"}}}
	tests := []FrozenCase{{Case: Case{ID: "k", Steps: []Action{{Op: Insert, Table: "route"}, {Op: Insert, Table: "stop"}}}}}
	build := Attempt{Stage: StageBuild, Build: Build{Fidelity: BuildRejected, Statement: 4},
		Provenance: []FillProvenance{{Gap: "d", Statement: 0}, {Gap: "c", Statement: 3}}}
	if got := correctedGaps(build, &Correction{}, tests, program); !slices.Equal(got, []string{"c"}) {
		t.Errorf("build rejection names %v", got)
	}
	behaviour := Attempt{Stage: StageBehavior}
	if got := correctedGaps(behaviour, &Correction{CaseID: "k", Step: 1}, tests, program); !slices.Equal(got, []string{"d"}) {
		t.Errorf("behaviour difference on route names %v", got)
	}
	if got := correctedGaps(behaviour, &Correction{CaseID: "k", Step: 2}, tests, program); !slices.Equal(got, []string{"c"}) {
		t.Errorf("behaviour difference on stop names %v", got)
	}
	if got := correctedGaps(Attempt{Stage: StageStructure}, &Correction{}, tests, program); got != nil {
		t.Errorf("structural difference names %v", got)
	}
	if got := pickFills(map[string]string{"c": "x", "d": "y"}, nil); len(got) != 0 {
		t.Errorf("no ids picked %v", got)
	}
}

// The real transport accepts a hybrid request, which has no schema
// description, and refuses one that carries a description, a name map or
// no gaps.
func TestHTTPModelSendsHybridRequests(t *testing.T) {
	gap := FragmentGap{ID: "check_1", Kind: gaps.Check, Table: "t", Site: "ck", SourceExpression: "abs(x) > 0"}
	for _, kind := range []HTTPModelKind{OpenAIResponses, LMStudioChat} {
		t.Run(string(kind), func(t *testing.T) {
			const fragments = `{"fragments":[{"id":"check_1","sql":"abs(x) > 0"}]}`
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				if strings.Contains(string(raw), "source_schema") || !strings.Contains(string(raw), "smt_fragments") {
					t.Error("hybrid request carried a schema description or lost its strict schema")
				}
				reply, _ := json.Marshal(fragments)
				if kind == OpenAIResponses {
					fmt.Fprintf(w, `{"model":"fixture","status":"completed","output":[{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":%s}]}],"usage":{"input_tokens":1,"output_tokens":1}}`, reply)
				} else {
					fmt.Fprintf(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":%s}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`, reply)
				}
			}))
			defer server.Close()
			model, err := NewHTTPModel(HTTPModelOptions{Kind: kind, Route: ProviderRoute{Endpoint: server.URL, Model: "fixture"}, Key: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			defer model.CloseIdleConnections()
			req := ModelRequest{Role: Translator, MaxOutputTokens: 1024, TargetEngine: "postgres", Gaps: []FragmentGap{gap}}
			reply, err := model.Generate(t.Context(), req)
			if err != nil {
				t.Fatalf("hybrid request refused: %v", err)
			}
			if fills, err := parseFragmentReply(reply.Content, []string{"check_1"}); err != nil || fills["check_1"] != "abs(x) > 0" {
				t.Fatalf("reply: %v", err)
			}
			for name, edit := range map[string]func(*ModelRequest){
				"description": func(r *ModelRequest) { r.SourceDescription = "schema" },
				"name map": func(r *ModelRequest) {
					r.TargetNames = []NameBinding{{Kind: "table", Table: "t", Logical: "t", Physical: "t"}}
				},
				"no gaps": func(r *ModelRequest) { r.Gaps = []FragmentGap{} },
				// Gaps belong only to a translator request. Everything else here
				// is a valid test-author request, so only that guard refuses it.
				"test author with gaps": func(r *ModelRequest) {
					r.Role, r.SourceDescription = TestAuthor, "schema"
					r.TargetProfile, r.Correction = EngineProfile{}, nil
				},
			} {
				bad := req
				edit(&bad)
				var provider *ProviderError
				if _, err := model.Generate(t.Context(), bad); !errors.As(err, &provider) || provider.Kind != ProviderPolicy {
					t.Errorf("%s: %v", name, err)
				}
			}
		})
	}
}

// Review finding: a gap repair whose replacement fails never costs the
// run. The author's second reply is not JSON and no static repair is
// left, so the first suite and its reference come back and the run goes
// on to the same outcome.
func TestPlanHybridSurvivesAFailedGapRepair(t *testing.T) {
	translator := &scriptedTranslator{t: t, replies: []func(ModelRequest) map[string]string{byKind(routesCheck, routesDefault)}}
	result, err, _, _ := hybridPlanAuthoredBy(t, hybridRoutesCatalog, translator, nil, func(call int, _ *fakeScratchDB) string {
		if call == 1 {
			return nativeRoutesCases
		}
		return "not json"
	})
	r := result.Bundle.Report
	if err != nil || r.Selected == nil || r.Outcome != Incomplete || r.TestCalls != 2 || len(result.Bundle.Tests) == 0 {
		t.Fatalf("plan: %v, stop %s, outcome %s, %d author calls", err, r.Stop, r.Outcome, r.TestCalls)
	}
	if !slices.Equal(r.DiscardedSuites, []DiscardedSuite{{"", gapRepairFailed}}) || r.SuiteSHA == "" {
		t.Fatalf("discarded %+v, suite %q", r.DiscardedSuites, r.SuiteSHA)
	}
}

// Re-review finding: a scratch cleanup the replacement's reference cannot
// confirm is not the suite's fault, so it stops the run as it always did.
func TestPlanHybridGapRepairStopsOnUnconfirmedCleanup(t *testing.T) {
	translator := &scriptedTranslator{t: t, replies: []func(ModelRequest) map[string]string{byKind(routesCheck, routesDefault)}}
	_, err, _, _ := hybridPlanAuthoredBy(t, hybridRoutesCatalog, translator, nil, func(call int, source *fakeScratchDB) string {
		source.failDrop = call == 2
		return nativeRoutesCases
	})
	var run *RunError
	if !errors.As(err, &run) || run.Stage != StageCleanup || len(translator.requests) != 0 {
		t.Fatalf("cleanup failure during a gap repair: %v, %d translator calls", err, len(translator.requests))
	}
}
