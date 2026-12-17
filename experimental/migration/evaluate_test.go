package migration

import "testing"

func TestSelectionUsesCaseOutcomesRatherThanTotals(t *testing.T) {
	outcomes := func(verdicts ...Verdict) Attempt {
		a := Attempt{}
		for i, v := range verdicts {
			id := string(rune('a' + i))
			a.Cases = append(a.Cases, CaseResult{ID: id, Digest: id + "_digest", Verdict: v})
		}
		return a
	}
	best := outcomes(MatchedAcceptance, EffectMismatch, InvalidWrite, EffectMismatch)
	for _, tt := range []struct {
		name string
		next Attempt
		want bool
	}{
		{"higher total with a regression", outcomes(EffectMismatch, MatchedAcceptance, MatchedRejection, EffectMismatch), false},
		{"new unverified case", outcomes(MatchedAcceptance, Unverified, MatchedRejection, EffectMismatch), false},
		{"new lost valid write", outcomes(MatchedAcceptance, LostValidWrite, MatchedRejection, EffectMismatch), false},
		{"smaller coverage", outcomes(MatchedAcceptance, MatchedAcceptance, MatchedRejection), false},
		{"tie", best, false},
		{"strict superset", outcomes(MatchedAcceptance, MatchedAcceptance, MatchedRejection, EffectMismatch), true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := improves(best, tt.next); got != tt.want {
				t.Fatalf("improves = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestKnownDifferenceAcrossUnresolvedWarningAndZeroAffectedWrites(t *testing.T) {
	source := []StepObservation{
		{Step: 1, Kind: Accepted, Affected: new(int64), Warnings: []ScratchWarning{{Level: "Warning", Code: "fixture"}}},
		{Step: 2, Kind: Accepted, Affected: new(int64)},
	}
	target := append([]StepObservation(nil), source...)
	var one int64 = 1
	source[1].Affected = &one
	if verdict, step := compareCase(source, target); verdict != EffectMismatch || step != 2 {
		t.Fatalf("known affected-row difference was lost: %s at %d", verdict, step)
	}
	target[1].Affected = &one
	if verdict, step := compareCase(source, target); verdict != Unverified || step != 1 {
		t.Fatalf("unresolved warning was interpreted as a match: %s at %d", verdict, step)
	}
	catalog := syntheticRoutes("postgres", "lab", true)
	rows := []TableSnapshot{{Table: "route", Rows: []map[string]Value{}}, {Table: "stop", Rows: []map[string]Value{}}}
	c := Case{ID: "no_effect", Steps: []Action{{Op: Delete, Table: "route"}}}
	steps, issue := normalizeObservation(catalog, c, []StepObservation{{Step: 1, Kind: Accepted, Affected: new(int64), Tables: rows}})
	if issue != "" || len(steps) != 1 || *steps[0].Affected != 0 {
		t.Fatalf("known zero was recorded as missing: %s", issue)
	}
	if gaps := coverage(catalog, []Operation{Delete}, []FrozenCase{{Case: c}}, []ReferenceResult{{First: steps}}); len(gaps) != 2 {
		t.Fatalf("a zero-row operation qualified useful coverage: %v", gaps)
	}
}
