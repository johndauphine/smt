package migration

// gap_gates.go owns the three gap gates of a hybrid run (phase 4,
// milestone 3; decisions 8 and 9 of the hybrid plan).
//
//   - Exercised: the frozen suite drove the gap on the source. A default
//     needs an accepted insert that omitted its column; a check needs an
//     accepted write to its table and a rejection naming that check.
//   - Sensitive: the suite could tell the gap from its absence. A missing
//     default stores NULL (or rejects a NOT NULL column), so a default is
//     sensitive when such an insert stored a non-NULL value. A rejection
//     naming a check cannot happen without that check.
//   - Matched: every case that exercised the gap matched the source in the
//     selected attempt.
//
// The first two are known from the source reference before any fragment
// exists. Everything here is a pure function of saved evidence, so replay
// recomputes it. It must never read a fill: the gates judge the suite and
// the observed behaviour, not the text a model wrote.

import (
	"context"
	"slices"

	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/logging"
)

// GapVerified is the status of a gap that passed all three gates. Callers
// outside the package, such as the CLI report, count verified gaps by it.
const GapVerified = "verified"

// Gap statuses and the reasons an unverified gap gives.
const (
	gapVerified = GapVerified
	// gapNotJudged marks a gap in a run that stopped before its gates ran.
	gapNotJudged = "gap_not_judged"
	// gapNotExercised fails gate 1: the suite never drove the gap.
	gapNotExercised = "gap_not_exercised"
	// gapInsensitive fails gate 3: the suite could not tell the gap from
	// its absence.
	gapInsensitive = "gap_tests_insensitive"
	// gapNotRehearsed: no attempt reached behavioural comparison.
	gapNotRehearsed = "gap_not_rehearsed"
	// gapDiffers fails gate 2: a case that exercised the gap differed.
	gapDiffers = "gap_behaviour_differs"
)

// gapCoverageUnconfirmed is the fixed code of the one repair a gap that
// fails gate 1 or 3 may earn (decision 9). The feedback carries the gap
// IDs and nothing the source observed.
const gapCoverageUnconfirmed = "gap_coverage_unconfirmed"

// gapEvidence is what the source reference shows about one gap.
type gapEvidence struct {
	exercised, sensitive bool
	// cases holds the IDs of frozen cases with an action that drove the gap.
	cases []string
}

// sourceGapEvidence reads one gap's evidence from the frozen suite and its
// source reference. Only references without an issue count, because a
// case the source did not confirm is excluded from the suite's evidence.
func sourceGapEvidence(g GapReport, tests []FrozenCase, source []ReferenceResult) gapEvidence {
	var e gapEvidence
	accepted, attributed := false, false
	for i, test := range tests {
		if i >= len(source) || source[i].Issue != "" {
			continue
		}
		steps := source[i].First
		drove := false
		for s, ob := range steps {
			if s >= len(test.Case.Steps) {
				break
			}
			a := test.Case.Steps[s]
			if a.Table != g.Table {
				continue
			}
			switch g.Kind {
			case gaps.Default:
				if _, set := a.Values[g.Site]; a.Op != Insert || set || ob.Kind != Accepted {
					continue
				}
				var before []TableSnapshot
				if s > 0 {
					before = steps[s-1].Tables
				}
				row, ok := oneInserted(before, ob.Tables, g.Table)
				if !ok {
					continue
				}
				drove, e.exercised = true, true
				if v, present := row[g.Site]; present && v.Kind != Null {
					e.sensitive = true
				}
			case gaps.Check:
				switch {
				// A write that changed no row never evaluated the check.
				case ob.Kind == Accepted && (a.Op == Insert || a.Op == Update) && ob.Affected != nil && *ob.Affected > 0:
					drove, accepted = true, true
				case ob.Kind == Rejected && ob.Reason != nil && *ob.Reason == (Reason{RejectCheck, g.Table, g.Site}):
					drove, attributed = true, true
				}
			}
		}
		if drove {
			e.cases = append(e.cases, test.Case.ID)
		}
	}
	if g.Kind == gaps.Check {
		e.exercised, e.sensitive = accepted && attributed, attributed
	}
	return e
}

// uncoveredGaps lists, in order, the gaps that fail gate 1 or 3 on the
// source reference. Their fragments may be right, so corrections never
// name them.
func uncoveredGaps(reports []GapReport, tests []FrozenCase, source []ReferenceResult) []string {
	var out []string
	for _, g := range reports {
		if e := sourceGapEvidence(g, tests, source); !e.exercised || !e.sensitive {
			out = append(out, g.ID)
		}
	}
	return out
}

// judgeGaps returns the reports with every gap's status from the three
// gates. selected is the selected attempt, or nil when none reached
// behavioural comparison.
func judgeGaps(reports []GapReport, tests []FrozenCase, source []ReferenceResult, selected *Attempt) []GapReport {
	out := slices.Clone(reports)
	for i, g := range out {
		e := sourceGapEvidence(g, tests, source)
		out[i].Status, out[i].Reason = gapUnverified, ""
		switch {
		case !e.exercised:
			out[i].Reason = gapNotExercised
		case !e.sensitive:
			out[i].Reason = gapInsensitive
		case selected == nil:
			out[i].Reason = gapNotRehearsed
		case slices.ContainsFunc(e.cases, func(id string) bool { return !caseMatched(selected.Cases, id) }):
			out[i].Reason = gapDiffers
		default:
			out[i].Status = gapVerified
		}
		logging.Debug("gap %s: status %s %s", g.ID, out[i].Status, out[i].Reason)
	}
	return out
}

// caseMatched reports whether the attempt matched the source on one case.
func caseMatched(results []CaseResult, id string) bool {
	i := slices.IndexFunc(results, func(c CaseResult) bool { return c.ID == id })
	return i >= 0 && matched(results[i].Verdict)
}

// repairGapCoverage spends the run's one reference-based repair on gaps
// the suite failed to exercise or could not tell from their absence
// (decision 9). When it asks for a new proposal it returns a copy of the
// bundle holding the suite it replaced, for keepBetterSuite; it returns nil
// when spent, and when every gap passes gates 1 and 3.
func repairGapCoverage(b *Bundle, spent bool) *Bundle {
	if !b.Hybrid || spent {
		return nil
	}
	ids := uncoveredGaps(b.Report.Gaps, b.Tests, b.Source)
	if len(ids) == 0 {
		return nil
	}
	logging.Info("hybrid run %s: %d gaps lack source coverage; asking the test author for one repair", b.Report.RunID, len(ids))
	kept := *b
	b.Report.TestRepairs = append(b.Report.TestRepairs, TestFeedback{Issue: gapCoverageUnconfirmed, Gaps: ids})
	discardSuite(b, gapCoverageUnconfirmed)
	return &kept
}

// Issues recorded when the gap repair's replacement is itself discarded.
const (
	gapRepairFailed    = "gap_repair_failed"
	gapRepairNotBetter = "gap_repair_not_better"
)

// keepBetterSuite settles the gap repair. A gap repair answers advisory
// coverage findings, so it must never cost the run: when the replacement
// fails to propose, freeze or compile, its connected scenario fails on the
// source, or it leaves at least as many gaps uncovered, the suite it
// replaced comes back with its reference, and the replacement is recorded
// as the discarded suite. Scratch failures never reach it: runPlan returns
// them. It returns an error only for a cancelled run.
func keepBetterSuite(ctx context.Context, b *Bundle, kept *Bundle, err error) error {
	r := &b.Report
	issue := ""
	switch {
	case err != nil && ctx.Err() != nil:
		return err
	case err != nil:
		issue = gapRepairFailed
		logging.Info("hybrid run %s: the gap repair's replacement failed (%v); keeping the earlier suite", r.RunID, err)
	default:
		before := len(uncoveredGaps(kept.Report.Gaps, kept.Tests, kept.Source))
		after := len(uncoveredGaps(r.Gaps, b.Tests, b.Source))
		if after < before {
			logging.Info("hybrid run %s: the gap repair left %d of %d gaps uncovered", r.RunID, after, before)
			return nil
		}
		issue = gapRepairNotBetter
		logging.Info("hybrid run %s: the gap repair left %d gaps uncovered, not fewer than %d; keeping the earlier suite", r.RunID, after, before)
	}
	r.DiscardedSuites[len(r.DiscardedSuites)-1] = DiscardedSuite{SuiteSHA: r.SuiteSHA, Issue: issue}
	b.Tests, b.Holdouts, b.Source, b.SourceBuild = kept.Tests, kept.Holdouts, kept.Source, kept.SourceBuild
	r.SuiteSHA, r.Counts, r.Excluded, r.ProposalIssues = kept.Report.SuiteSHA, kept.Report.Counts, kept.Report.Excluded, kept.Report.ProposalIssues
	return nil
}

// discardSuite records the frozen suite a repair replaces and clears its
// state, so a replacement that fails early never saves a mix of two suites.
func discardSuite(b *Bundle, issue string) {
	r := &b.Report
	r.DiscardedSuites = append(r.DiscardedSuites, DiscardedSuite{SuiteSHA: r.SuiteSHA, Issue: issue})
	b.Tests, b.Holdouts, b.Source, b.SourceBuild = nil, nil, nil, Build{}
	r.SuiteSHA, r.Counts, r.Excluded, r.ProposalIssues = "", CaseCounts{}, nil, nil
}
