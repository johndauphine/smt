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
