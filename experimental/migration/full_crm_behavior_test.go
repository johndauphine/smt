//go:build smt_scratch_integration

package migration

import (
	"context"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strings"
	"testing"
)

type crmStep struct {
	Table        string
	Op           Operation
	Phase        int
	Affected     int64
	Rejection    string
	Code         string
	RoundingNote bool
	State        crmState
}
type crmRunEvidence struct {
	Capture crmCapture
	Steps   []crmStep
}

func crmAct(ctx context.Context, s *nativeScratchSession, c crmCapture, i, phase int, action Action) (crmStep, error) {
	var step crmStep
	table := c.Tables[i]
	step.Table, step.Op, step.Phase = strings.ToLower(table.Name), action.Op, phase
	stmt, args, err := crmWrite(s, table, action)
	if err != nil {
		return step, err
	}
	if !s.holdsLock(ctx) {
		return step, fmt.Errorf("lease lost before action")
	}
	result, execErr := s.writer.ExecContext(ctx, stmt, args...)
	if execErr != nil {
		step.Code = crmDBError(execErr)
		rejection, ok := classifyScratchError(c.Engine, execErr)
		if phase != 2 || !ok || rejection.category != RejectNull {
			return step, fmt.Errorf("unexpected rejection %s", step.Code)
		}
		column := sortedKeys(action.Values)[0]
		if !matchesNativeObject(table.Name, column, rejection, true) || c.Engine == "postgres" && rejection.detail != table.Name {
			return step, fmt.Errorf("unattributed NOT NULL rejection %s", step.Code)
		}
		step.Rejection = "null:" + column
	} else {
		step.Affected, err = result.RowsAffected()
		if err != nil || step.Affected != 1 {
			return step, fmt.Errorf("did not affect exactly one row")
		}
		if phase == 2 {
			return step, fmt.Errorf("accepted a NULL write to expected required column")
		}
	}
	if c.Engine == "mysql" {
		step.RoundingNote, err = crmDiagnostics(ctx, s, table, step)
		if err != nil {
			return step, err
		}
	}
	step.State, err = crmSnapshot(ctx, s, c)
	if err == nil && step.RoundingNote && !crmRoundedTotal(step.State[step.Table]) {
		return step, fmt.Errorf("unverified rounding of computed line_total")
	}
	return step, err
}

// MySQL emits a Note even for the native fixture's ordinary rounding of
// a generated DECIMAL(15,2). Check its exact provenance and the stored
// arithmetic. Never waive a Warning, a different field, or a second note.
func crmDiagnostics(ctx context.Context, s *nativeScratchSession, table Table, step crmStep) (bool, error) {
	rows, err := s.writer.QueryContext(ctx, "SHOW WARNINGS LIMIT 2")
	if err != nil {
		return false, fmt.Errorf("missing MySQL diagnostics")
	}
	defer rows.Close()
	rounding := false
	if rows.Next() {
		var level, message string
		var code int
		if rows.Scan(&level, &code, &message) != nil {
			return false, fmt.Errorf("invalid MySQL diagnostics")
		}
		if level == "Error" && code == 1048 && step.Rejection != "" {
			// Already attributed by the driver error, prior to this query.
		} else if crmRoundingNote(table, step, level, code, message) {
			rounding = true
		} else {
			return false, fmt.Errorf("unverified MySQL %s %d", level, code)
		}
		if rows.Next() {
			return false, fmt.Errorf("additional MySQL diagnostics")
		}
	}
	if rows.Err() != nil {
		return false, fmt.Errorf("incomplete MySQL diagnostics")
	}
	return rounding, nil
}

func crmRoundingNote(t Table, step crmStep, level string, code int, message string) bool {
	c, ok := columnFact(t, "line_total")
	return ok && step.Table == "order_items" && step.Phase <= 1 && step.Affected == 1 && c.NativeType == "decimal(15,2)" && c.Computed != "" && c.StoredComputed &&
		level == "Note" && code == 1265 && message == "Data truncated for column 'line_total' at row 1"
}

func crmRoundedTotal(row map[string]any) bool {
	var numbers []*big.Rat
	for _, k := range []string{"quantity", "unit_price", "discount_pct", "line_total"} {
		s, ok := row[k].(string)
		if !ok || !validNumber(s) {
			return false
		}
		v, ok := new(big.Rat).SetString(s)
		if !ok {
			return false
		}
		numbers = append(numbers, v)
	}
	q, price, discount, total := numbers[0], numbers[1], numbers[2], numbers[3]
	fraction := discount.Quo(discount, big.NewRat(100, 1))
	result := q.Mul(q, price)
	result.Mul(result, new(big.Rat).Sub(big.NewRat(1, 1), fraction))
	rounded, ok := new(big.Rat).SetString(result.FloatString(2))
	return ok && result.Cmp(rounded) != 0 && total.Cmp(rounded) == 0
}

func (l crmLab) runScenario(t *testing.T, target bool, path string, expected *crmCapture) crmRunEvidence {
	t.Helper()
	var run crmRunEvidence
	l.capture(t, target, func(s *nativeScratchSession, c crmCapture) {
		run.Capture = c
		if expected != nil {
			if err := crmShape(*expected, c); err != nil {
				digest := fullSave(t, path+".partial.json", run)
				t.Fatalf("refused before writes: %v, partial=%s", err, digest)
			}
		}
		if !target {
			for i, table := range c.Tables {
				if err := crmCheckCase(table, l.plan.cases[i]); err != nil {
					t.Fatal(err)
				}
			}
		}
		ctx, cancel := s.operationContext(t.Context())
		prior, err := crmSnapshot(ctx, s, c)
		cancel()
		if err != nil || len(prior) != 0 {
			t.Fatalf("initial state was not verified empty: %v", err)
		}
		for phase := range 4 {
			for k := range 15 {
				i := k
				if phase == 3 {
					i = 14 - k
				}
				ctx, cancel := s.operationContext(t.Context())
				step, err := crmAct(ctx, s, c, i, phase, l.plan.cases[i].Steps[phase])
				cancel()
				if err != nil {
					run.Steps = append(run.Steps, step)
					digest := fullSave(t, path+".partial.json", run)
					t.Fatalf("target=%t %s phase %d %s: %v, partial=%s", target, step.Table, phase+1, step.Op, err, digest)
				}
				expected := 15
				if phase == 0 {
					expected = k + 1
				}
				if phase == 3 {
					expected = 14 - k
				}
				_, present := step.State[step.Table]
				if len(step.State) != expected || present != (phase != 3) || phase == 1 && jsonDigest(prior[step.Table]) == jsonDigest(step.State[step.Table]) ||
					phase == 2 && jsonDigest(step.State) != jsonDigest(prior) {
					t.Fatalf("unexpected change or no-op on %s phase %d", step.Table, phase+1)
				}
				run.Steps = append(run.Steps, step)
				prior = step.State
			}
		}
	})
	digest := fullSave(t, path+".json", run)
	t.Logf("capture target=%t %s steps=%d state=%s evidence=%s", target, run.Capture.Engine, len(run.Steps), jsonDigest(run.Steps), digest)
	return run
}

func crmCompare(a, b []crmStep) (int, []string) {
	if len(a) != len(b) {
		return 0, []string{"step count"}
	}
	var differences []string
	matched := 0
	for i, x := range a {
		y := b[i]
		if x.Op != y.Op || x.Table != y.Table || x.Phase != y.Phase || x.Affected != y.Affected || x.Rejection != y.Rejection {
			differences = append(differences, fmt.Sprintf("outcome step %d", i+1))
			continue
		}
		if jsonDigest(x.State) == jsonDigest(y.State) {
			matched++
			continue
		}
		for _, table := range slices.Sorted(maps.Keys(x.State)) {
			for _, col := range slices.Sorted(maps.Keys(x.State[table])) {
				if v, ok := y.State[table][col]; !ok || jsonDigest(x.State[table][col]) != jsonDigest(v) {
					name := table + "." + col
					if !slices.Contains(differences, name) {
						differences = append(differences, name)
					}
				}
			}
		}
	}
	return matched, differences
}

func TestFullCRMRounding(t *testing.T) {
	const diagnostic = "Data truncated for column 'line_total' at row 1"
	table := Table{ColumnFacts: []ColumnFact{{Name: "line_total", NativeType: "decimal(15,2)", Computed: "product", StoredComputed: true}}}
	step := crmStep{Table: "order_items", Phase: 1, Affected: 1}
	if !crmRoundingNote(table, step, "Note", 1265, diagnostic) ||
		crmRoundingNote(table, step, "Warning", 1265, diagnostic) || crmRoundingNote(table, step, "Note", 1265, "Data truncated for column 'quantity' at row 1") || crmRoundingNote(table, step, "Note", 1264, diagnostic) {
		t.Fatal("incorrect provenance for rounding")
	}
	table.ColumnFacts[0].Computed = ""
	if crmRoundingNote(table, step, "Note", 1265, diagnostic) {
		t.Error("accepted truncation on an ordinary column")
	}
	row := map[string]any{"quantity": "2.5", "unit_price": "25.5", "discount_pct": "10", "line_total": "57.38"}
	if !crmRoundedTotal(row) {
		t.Fatal("half cent must round up")
	}
	for _, v := range []any{"57.37", "57.381", nil} {
		row["line_total"] = v
		if crmRoundedTotal(row) {
			t.Errorf("accepted unverified rounding %v", v)
		}
	}
}

func TestFullCRMCompare(t *testing.T) {
	a := crmStep{Table: "orders", Op: Update, Phase: 2, Rejection: "null:order_no", Code: "mysql 1048", State: crmState{"orders": {"order_no": "A", "notes": nil}}}
	b := a
	b.Code = "postgres 23502"
	matches := func() bool { n, _ := crmCompare([]crmStep{a}, []crmStep{b}); return n == 1 }
	if !matches() {
		t.Fatal("equivalent rejection should match across engines")
	}
	b.Rejection = "null:other"
	if matches() {
		t.Error("wrong rejection reason matched")
	}
	b.Rejection = a.Rejection
	b.State = crmState{"orders": {"order_no": "A", "notes": ""}}
	if matches() {
		t.Error("rejection changed NULL to empty text")
	}
	b.State = crmState{"orders": {"order_no": "A"}}
	if matches() {
		t.Error("missing observation matched")
	}
	if n, _ := crmCompare([]crmStep{a}, nil); n != 0 {
		t.Error("missing step matched")
	}
}

func TestFullCRMBehavior(t *testing.T) {
	crmRun(t, func(t *testing.T, l crmLab, path string) {
		src := l.runScenario(t, false, path+"_source", nil)
		again := l.runScenario(t, false, path+"_source_repeat", &src.Capture)
		if jsonDigest(src.Steps) != jsonDigest(again.Steps) {
			t.Fatal("unstable source observations")
		}
		dst := l.runScenario(t, true, path+"_target", &src.Capture)
		replay := l.runScenario(t, true, path+"_target_repeat", &dst.Capture)
		if jsonDigest(dst.Steps) != jsonDigest(replay.Steps) {
			t.Fatal("target replay changed observations")
		}
		crmScope(t, src.Capture, dst.Capture)
		matched, diffs := crmCompare(src.Steps, dst.Steps)
		t.Logf("source and target replay stable, matched=%d/60 different=%v", matched, diffs)
		if matched != 60 {
			t.Error("full CRM behavior differed")
		}
	})
}
