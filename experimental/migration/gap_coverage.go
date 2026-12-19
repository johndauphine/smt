package migration

// gap_coverage.go owns what the test author learns about a hybrid run's
// gaps, and the static, pre-freeze review of whether a proposal plans to
// cover them (phase 4, milestone 2). It also owns the independent
// rejection cases a connected proposal may carry beside its one case per
// table.
//
// It must never give the author a fill, a target name, a source expression
// or anything observed on a database: the gap list comes from the source
// catalog and the renderer's capabilities alone, so role isolation holds.
// The review here is advisory. The gap gates, computed from the frozen
// suite's source observations, have the final say.

import (
	"fmt"
	"strings"

	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/logging"
)

// rejectionPrefix starts the ID of an independent rejection case in a
// connected proposal. The prefix is reserved: a case that uses it is never
// taken as one of the per-table cases.
const rejectionPrefix = "reject_"

// maxRejectionCases bounds the rejection cases one connected proposal may
// add. They have their own limit beside the per-table cases, so even a
// forty-table schema keeps room for rejection coverage.
const maxRejectionCases = 8

// maxWireCases is the most cases a proposal reply may hold: forty table
// cases in connected mode plus its rejection cases. An independent-case
// proposal is still held to maxCases.
const maxWireCases = maxCases + maxRejectionCases

// gapCoverageIssue is the fixed code of a static finding that names a gap
// the proposal plans no coverage for.
const gapCoverageIssue = "gap_coverage_not_planned"

// TestGap names one gap of a hybrid run for the test author, by source
// name. It never carries a fill, a target name or the source expression.
type TestGap struct {
	ID    string    `json:"id"`
	Kind  gaps.Kind `json:"kind"`
	Table string    `json:"table"`
	// Column is a default gap's column; Check is a check gap's constraint.
	Column string `json:"column,omitempty"`
	Check  string `json:"check,omitempty"`
}

// testGaps converts the run's gap reports into the author's list. It
// returns nil when the run has no gaps, so a non-hybrid request and a
// gap-free hybrid request look the same to the author.
func testGaps(reports []GapReport) []TestGap {
	var out []TestGap
	for _, g := range reports {
		gap := TestGap{ID: g.ID, Kind: g.Kind, Table: g.Table}
		switch g.Kind {
		case gaps.Default:
			gap.Column = g.Site
		case gaps.Check:
			gap.Check = g.Site
		default:
			continue
		}
		out = append(out, gap)
	}
	return out
}

// gapCoverageInstructions tell the author how each gap kind is covered.
// A default's coverage comes first: it overrides the general advice to
// exercise optional fields.
const gapCoverageInstructions = ` The request lists gaps: parts of the schema whose behaviour must be shown by your tests. Cover every gap. For a "default" gap, include an insert into its table that omits that column, so the default applies; this takes priority over exercising optional fields, and in a connected scenario an update may still set the column explicitly. For a "check" gap, include an accepted write to its table and a separate case whose final step breaks that check alone.`

// connectedRejectionInstructions describe the optional rejection cases a
// connected proposal may add after its one case per table.
var connectedRejectionInstructions = fmt.Sprintf(` After the per-table cases you may add up to %d independent rejection cases. Each has an id starting with %q, at most %d steps, inserts its own parent rows, and ends with one write that breaks exactly one rule. They run on their own fresh database.`,
	maxRejectionCases, rejectionPrefix, maxSteps)

// connectProposal splits a connected proposal into its per-table cases and
// its rejection cases, composes the per-table cases into the connected
// scenario, and returns the scenario followed by the rejection cases.
func connectProposal(cases []Case, layout []connectedTable) ([]Case, TestFeedback) {
	var tables, rejections []Case
	for _, c := range cases {
		if strings.HasPrefix(c.ID, rejectionPrefix) {
			rejections = append(rejections, c)
		} else {
			tables = append(tables, c)
		}
	}
	if len(rejections) > maxRejectionCases {
		return nil, TestFeedback{Issue: "too_many_rejection_cases"}
	}
	if len(tables) > maxCases {
		return nil, TestFeedback{Issue: "expected_one_unique_case_per_table"}
	}
	scenario, finding := connectCases(tables, layout)
	if finding.Issue != "" {
		return nil, finding
	}
	logging.Debug("connected proposal: %d tables, %d rejection cases", len(layout), len(rejections))
	return append([]Case{scenario}, rejections...), TestFeedback{}
}

// gapCoverageFinding reports the first gap the proposal plans no coverage
// for, by ID only. A default needs an insert into its table that omits the
// column. A check needs a planned accepted write to its table, and a case
// whose final step writes the table, which is where a rejection is
// planned. Whether the source then confirms the coverage is for the gates.
func gapCoverageFinding(cases []Case, reports []GapReport) TestFeedback {
	for _, g := range testGaps(reports) {
		if !plansCoverage(cases, g) {
			return TestFeedback{Issue: gapCoverageIssue, Gaps: []string{g.ID}}
		}
	}
	return TestFeedback{}
}

// plansCoverage reports whether the cases plan coverage for one gap.
func plansCoverage(cases []Case, g TestGap) bool {
	accepted, rejected := false, false
	for _, c := range cases {
		for i, a := range c.Steps {
			if a.Table != g.Table {
				continue
			}
			final := i == len(c.Steps)-1 && !connected(c)
			switch g.Kind {
			case gaps.Default:
				if _, set := a.Values[g.Column]; a.Op == Insert && !set {
					return true
				}
			case gaps.Check:
				if final && a.Op != Delete {
					rejected = true
				} else if a.Op == Insert && !nullProbe(c, i) {
					accepted = true
				}
			}
		}
	}
	return accepted && rejected
}
