package migration

// Tests for phase 4 milestone 3: the three gap gates, the shared gap
// repair (decision 9), and the outcome cap. The phase's done-criterion is
// TestUnexercisedAndInsensitiveGapsBlockVerification.

import (
	"context"
	"slices"
	"testing"

	"github.com/johndauphine/smt/internal/ddl/gaps"
)

var (
	gateDefault = GapReport{ID: "default:t:c", Kind: gaps.Default, Table: "t", Site: "c", Status: gapUnverified, Reason: gapNotJudged}
	gateCheck   = GapReport{ID: "check:t:ck_t", Kind: gaps.Check, Table: "t", Site: "ck_t", Status: gapUnverified, Reason: gapNotJudged}
)

func num(text string) Value { return Value{Kind: Number, Text: text} }

// insertCase is a one-step case inserting values into t, with the source
// accepting it and storing row, or rejecting it with reason when row is nil.
func insertCase(id string, values map[string]Value, row map[string]Value, reason *Reason) (FrozenCase, ReferenceResult) {
	c := Case{ID: id, Steps: []Action{{Op: Insert, Table: "t", Values: values}}}
	ob := StepObservation{Step: 1, Kind: Accepted, Affected: pointer(1), Tables: []TableSnapshot{{Table: "t", Rows: []map[string]Value{}}}}
	if row != nil {
		ob.Tables[0].Rows = []map[string]Value{row}
	} else {
		ob.Kind, ob.Affected, ob.Reason = Rejected, pointer(0), reason
	}
	steps := []StepObservation{ob}
	return FrozenCase{Case: c, Digest: jsonDigest(c.Steps)}, ReferenceResult{ID: id, First: steps, Second: steps}
}

// suite builds a frozen suite and its reference from cases.
func suite(cases ...func() (FrozenCase, ReferenceResult)) ([]FrozenCase, []ReferenceResult) {
	var tests []FrozenCase
	var refs []ReferenceResult
	for _, make := range cases {
		test, ref := make()
		tests, refs = append(tests, test), append(refs, ref)
	}
	return tests, refs
}

func omitted(value string) func() (FrozenCase, ReferenceResult) {
	return func() (FrozenCase, ReferenceResult) {
		row := map[string]Value{"id": num("1"), "c": {Kind: Null}}
		if value != "" {
			row["c"] = num(value)
		}
		return insertCase("omits_c_"+value, map[string]Value{"id": num("1")}, row, nil)
	}
}

func supplied() (FrozenCase, ReferenceResult) {
	return insertCase("supplies_c", map[string]Value{"id": num("2"), "c": num("7")}, map[string]Value{"id": num("2"), "c": num("7")}, nil)
}

func checkRejected() (FrozenCase, ReferenceResult) {
	return insertCase("breaks_ck_t", map[string]Value{"id": num("3"), "c": num("-1")}, nil, &Reason{RejectCheck, "t", "ck_t"})
}

func otherRejection() (FrozenCase, ReferenceResult) {
	return insertCase("breaks_other", map[string]Value{"id": num("4"), "c": num("-1")}, nil, &Reason{RejectCheck, "t", "ck_other"})
}

// matchedAttempt matches every case of the suite, except those named.
func matchedAttempt(tests []FrozenCase, differing ...string) *Attempt {
	a := &Attempt{Stage: StageBehavior}
	for _, test := range tests {
		verdict := MatchedAcceptance
		if slices.Contains(differing, test.Case.ID) {
			verdict = EffectMismatch
		}
		a.Cases = append(a.Cases, CaseResult{ID: test.Case.ID, Verdict: verdict})
	}
	return a
}

func judgeOne(g GapReport, tests []FrozenCase, refs []ReferenceResult, selected *Attempt) GapReport {
	return judgeGaps([]GapReport{g}, tests, refs, selected)[0]
}

func TestGapGates(t *testing.T) {
	for _, trial := range []struct {
		name      string
		gap       GapReport
		cases     []func() (FrozenCase, ReferenceResult)
		differing []string
		noAttempt bool
		status    string
		reason    string
	}{
		{"default verified", gateDefault, []func() (FrozenCase, ReferenceResult){omitted("5"), supplied}, nil, false, gapVerified, ""},
		{"default never omitted", gateDefault, []func() (FrozenCase, ReferenceResult){supplied}, nil, false, gapUnverified, gapNotExercised},
		{"default stored null", gateDefault, []func() (FrozenCase, ReferenceResult){omitted(""), supplied}, nil, false, gapUnverified, gapInsensitive},
		{"default differs", gateDefault, []func() (FrozenCase, ReferenceResult){omitted("5"), supplied}, []string{"omits_c_5"}, false, gapUnverified, gapDiffers},
		// A difference only in a case that never drove the gap is not its.
		{"default other case differs", gateDefault, []func() (FrozenCase, ReferenceResult){omitted("5"), supplied}, []string{"supplies_c"}, false, gapVerified, ""},
		{"default not rehearsed", gateDefault, []func() (FrozenCase, ReferenceResult){omitted("5")}, nil, true, gapUnverified, gapNotRehearsed},
		{"check verified", gateCheck, []func() (FrozenCase, ReferenceResult){supplied, checkRejected}, nil, false, gapVerified, ""},
		{"check never rejected", gateCheck, []func() (FrozenCase, ReferenceResult){supplied}, nil, false, gapUnverified, gapNotExercised},
		{"check rejection only", gateCheck, []func() (FrozenCase, ReferenceResult){checkRejected}, nil, false, gapUnverified, gapNotExercised},
		{"check rejected by another check", gateCheck, []func() (FrozenCase, ReferenceResult){supplied, otherRejection}, nil, false, gapUnverified, gapNotExercised},
		{"check rejection differs", gateCheck, []func() (FrozenCase, ReferenceResult){supplied, checkRejected}, []string{"breaks_ck_t"}, false, gapUnverified, gapDiffers},
	} {
		t.Run(trial.name, func(t *testing.T) {
			tests, refs := suite(trial.cases...)
			selected := matchedAttempt(tests, trial.differing...)
			if trial.noAttempt {
				selected = nil
			}
			got := judgeOne(trial.gap, tests, refs, selected)
			if got.Status != trial.status || got.Reason != trial.reason {
				t.Fatalf("got %s %q, want %s %q", got.Status, got.Reason, trial.status, trial.reason)
			}
		})
	}

	// A case the source did not confirm is not evidence.
	tests, refs := suite(omitted("5"))
	refs[0].Issue = "source_observation_incomplete"
	if got := judgeOne(gateDefault, tests, refs, matchedAttempt(tests)); got.Reason != gapNotExercised {
		t.Fatalf("unconfirmed reference counted: %+v", got)
	}
}

// The phase 4 done-criterion: a suite that matches the source on every
// case still is not verified for the suite while a gap is unexercised or
// its tests are insensitive, and the two say why differently.
func TestUnexercisedAndInsensitiveGapsBlockVerification(t *testing.T) {
	outcome := func(cases ...func() (FrozenCase, ReferenceResult)) (Outcome, Outcome, GapReport) {
		tests, refs := suite(cases...)
		first := 0
		r := Report{Attempts: []Attempt{*matchedAttempt(tests)}, Selected: &first}
		r.Gaps = judgeGaps([]GapReport{gateDefault}, tests, refs, selectedAttempt(r))
		return suiteOutcome(r), attemptOutcome(r), r.Gaps[0]
	}
	suiteVerdict, verdict, gap := outcome(supplied)
	if suiteVerdict != VerifiedForSuite || verdict != Incomplete || gap.Reason != gapNotExercised {
		t.Fatalf("unexercised: suite %s, run %s, gap %+v", suiteVerdict, verdict, gap)
	}
	suiteVerdict, verdict, gap = outcome(omitted(""), supplied)
	if suiteVerdict != VerifiedForSuite || verdict != Incomplete || gap.Reason != gapInsensitive {
		t.Fatalf("insensitive: suite %s, run %s, gap %+v", suiteVerdict, verdict, gap)
	}
	if _, verdict, gap = outcome(omitted("5"), supplied); verdict != VerifiedForSuite || gap.Status != gapVerified {
		t.Fatalf("covered gap still blocks: %s %+v", verdict, gap)
	}
}

func TestGapRepairIsSharedAndNamesGapsOnly(t *testing.T) {
	tests, refs := suite(supplied, omitted(""))
	bundle := func() *Bundle {
		return &Bundle{Hybrid: true, Tests: slices.Clone(tests), Source: slices.Clone(refs),
			Report: Report{SuiteSHA: "suite", Gaps: []GapReport{gateDefault, gateCheck}}}
	}
	b := bundle()
	if repairGapCoverage(b, false) == nil {
		t.Fatal("uncovered gaps earned no repair")
	}
	want := TestFeedback{Issue: gapCoverageUnconfirmed, Gaps: []string{gateDefault.ID, gateCheck.ID}}
	r := b.Report
	if len(r.TestRepairs) != 1 || r.TestRepairs[0].Issue != want.Issue || !slices.Equal(r.TestRepairs[0].Gaps, want.Gaps) ||
		r.TestRepairs[0].Table != "" || r.TestRepairs[0].Column != "" || r.TestRepairs[0].Step != 0 {
		t.Fatalf("feedback %+v", r.TestRepairs)
	}
	if len(r.DiscardedSuites) != 1 || r.DiscardedSuites[0] != (DiscardedSuite{"suite", gapCoverageUnconfirmed}) || b.Tests != nil || b.Source != nil || r.SuiteSHA != "" {
		t.Fatalf("discarded %+v, %d tests left", r.DiscardedSuites, len(b.Tests))
	}
	// Spent, non-hybrid and fully covered runs get no repair.
	if repairGapCoverage(bundle(), true) != nil {
		t.Fatal("repair granted after the run's one repair was spent")
	}
	plain := bundle()
	plain.Hybrid = false
	if repairGapCoverage(plain, false) != nil {
		t.Fatal("non-hybrid run got a gap repair")
	}
	covered := bundle()
	covered.Tests, covered.Source = suite(omitted("5"), supplied, checkRejected)
	if repairGapCoverage(covered, false) != nil || covered.Report.TestRepairs != nil {
		t.Fatal("covered gaps earned a repair")
	}
}

func TestUncoveredGapsAreNotCorrected(t *testing.T) {
	tests, refs := suite(omitted("5"), supplied)
	if got := uncoveredGaps([]GapReport{gateDefault, gateCheck}, tests, refs); !slices.Equal(got, []string{gateCheck.ID}) {
		t.Fatalf("uncovered %q", got)
	}
	// A behaviour correction on t names only the gaps still correctable.
	program := []ProgramGap{{Gap: gaps.Gap{ID: gateDefault.ID, Table: "t"}}}
	attempt := Attempt{Stage: StageBehavior}
	base := &Correction{CaseID: tests[0].Case.ID, Step: 1}
	if got := correctedGaps(attempt, base, tests, program); !slices.Equal(got, []string{gateDefault.ID}) {
		t.Fatalf("corrected %q", got)
	}
}

// writeCase is a one-step write to table, accepted by the source with
// affected rows, for the check gate's accepted-write half.
func writeCase(id string, op Operation, table string, affected int64) func() (FrozenCase, ReferenceResult) {
	return func() (FrozenCase, ReferenceResult) {
		c := Case{ID: id, Steps: []Action{{Op: op, Table: table, Values: map[string]Value{"c": num("2")}}}}
		steps := []StepObservation{{Step: 1, Kind: Accepted, Affected: &affected, Tables: []TableSnapshot{{Table: table, Rows: []map[string]Value{}}}}}
		return FrozenCase{Case: c, Digest: jsonDigest(c.Steps)}, ReferenceResult{ID: id, First: steps, Second: steps}
	}
}

// Review finding: only a write that changed a row of the check's table
// evaluated the check, so only such a write counts as its accepted half.
func TestCheckGateNeedsAnEffectiveWriteToItsTable(t *testing.T) {
	for _, trial := range []struct {
		name  string
		write func() (FrozenCase, ReferenceResult)
		want  string
	}{
		{"update changing a row", writeCase("updates_t", Update, "t", 1), gapVerified},
		{"update changing no row", writeCase("updates_nothing", Update, "t", 0), gapNotExercised},
		{"delete", writeCase("deletes_t", Delete, "t", 1), gapNotExercised},
		{"write to another table", writeCase("inserts_u", Insert, "u", 1), gapNotExercised},
	} {
		tests, refs := suite(trial.write, checkRejected)
		got := judgeOne(gateCheck, tests, refs, matchedAttempt(tests))
		if trial.want == gapVerified && got.Status != gapVerified || trial.want != gapVerified && got.Reason != trial.want {
			t.Errorf("%s: %+v", trial.name, got)
		}
	}
}

// Review finding: the gap repair answers advisory findings, so a
// replacement that fails or covers no more gaps gives the earlier suite
// back, with its reference, and is itself recorded as discarded.
func TestGapRepairNeverCostsTheRun(t *testing.T) {
	tests, refs := suite(supplied, omitted(""))
	start := func() (*Bundle, *Bundle) {
		b := &Bundle{Hybrid: true, Tests: slices.Clone(tests), Source: slices.Clone(refs), Holdouts: tests[:1],
			SourceBuild: Build{Statement: 3},
			Report: Report{SuiteSHA: "first", Gaps: []GapReport{gateDefault, gateCheck}, Counts: CaseCounts{Proposed: 2},
				Excluded: []string{"x"}, ProposalIssues: []ProposalIssue{{}}}}
		kept := repairGapCoverage(b, false)
		if kept == nil {
			t.Fatal("uncovered gaps earned no repair")
		}
		return b, kept
	}
	restored := func(name string, b *Bundle, discarded DiscardedSuite) {
		r := b.Report
		if r.SuiteSHA != "first" || len(b.Tests) != 2 || len(b.Source) != 2 || len(r.TestRepairs) != 1 ||
			len(b.Holdouts) != 1 || b.SourceBuild.Statement != 3 || r.Counts.Proposed != 2 || len(r.Excluded) != 1 || len(r.ProposalIssues) != 1 ||
			!slices.Equal(r.DiscardedSuites, []DiscardedSuite{discarded}) {
			t.Errorf("%s: suite %q, %d tests, discarded %+v", name, r.SuiteSHA, len(b.Tests), r.DiscardedSuites)
		}
	}

	b, kept := start()
	if err := keepBetterSuite(t.Context(), b, kept, &RunError{StageReference, "source_observation_incomplete"}); err != nil {
		t.Fatalf("failed replacement stopped the run: %v", err)
	}
	restored("failed", b, DiscardedSuite{"", gapRepairFailed})

	b, kept = start()
	b.Tests, b.Source = suite(supplied)
	b.Report.SuiteSHA = "second"
	if err := keepBetterSuite(t.Context(), b, kept, nil); err != nil {
		t.Fatal(err)
	}
	restored("not better", b, DiscardedSuite{"second", gapRepairNotBetter})

	b, kept = start()
	b.Tests, b.Source = suite(omitted("5"))
	b.Report.SuiteSHA = "second"
	if err := keepBetterSuite(t.Context(), b, kept, nil); err != nil || b.Report.SuiteSHA != "second" || len(b.Tests) != 1 ||
		!slices.Equal(b.Report.DiscardedSuites, []DiscardedSuite{{"first", gapCoverageUnconfirmed}}) {
		t.Fatalf("better replacement not kept: %v, %+v", err, b.Report.DiscardedSuites)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	b, kept = start()
	if err := keepBetterSuite(ctx, b, kept, ctx.Err()); err == nil {
		t.Fatal("cancelled run went on")
	}
}
