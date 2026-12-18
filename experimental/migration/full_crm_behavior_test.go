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
	Probe        string `json:",omitempty"`
	Affected     int64
	Rejection    string
	Code         string
	RoundingNote bool
	State        crmState
}
type crmRunEvidence struct {
	Capture     crmCapture
	Steps       []crmStep
	EmailChecks []crmStep `json:",omitempty"`
}

func (r crmRunEvidence) stable(other crmRunEvidence) bool {
	return jsonDigest(r.Steps) == jsonDigest(other.Steps) && jsonDigest(r.EmailChecks) == jsonDigest(other.EmailChecks)
}

func crmAct(ctx context.Context, s *nativeScratchSession, c crmCapture, i, phase int, action Action, check string) (crmStep, error) {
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
	var nativeDetail string
	result, execErr := s.writer.ExecContext(ctx, stmt, args...)
	if execErr != nil {
		step.Code = crmDBError(execErr)
		rejection, ok := classifyScratchError(c.Engine, execErr)
		if !ok {
			return step, fmt.Errorf("unexpected rejection %s", step.Code)
		}
		nativeDetail = rejection.detail
		switch {
		case check != "":
			if !crmNamedCheck(c.Engine, table, check, rejection) {
				return step, fmt.Errorf("unattributed CHECK rejection %s", step.Code)
			}
			step.Rejection = "check:" + check
		case phase == 2 && rejection.category == RejectNull:
			column := sortedKeys(action.Values)[0]
			if !matchesNativeObject(table.Name, column, rejection, true) || c.Engine == "postgres" && rejection.detail != table.Name {
				return step, fmt.Errorf("unattributed NOT NULL rejection %s", step.Code)
			}
			step.Rejection = "null:" + column
		default:
			return step, &crmFinding{StageBehavior, "unexpected_rejection", fmt.Sprintf("table %s phase %d rejected (%s)", step.Table, phase+1, rejection.category)}
		}
	} else {
		step.Affected, err = result.RowsAffected()
		if err != nil || step.Affected != 1 {
			return step, fmt.Errorf("did not affect exactly one row")
		}
		if phase == 2 {
			return step, &crmFinding{StageBehavior, "accepted_required_null", fmt.Sprintf("accepted NULL for %s.%s", step.Table, sortedKeys(action.Values)[0])}
		}
	}
	if c.Engine == "mysql" {
		step.RoundingNote, err = crmDiagnostics(ctx, s, table, step, nativeDetail)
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
func crmDiagnostics(ctx context.Context, s *nativeScratchSession, table Table, step crmStep, nativeDetail string) (bool, error) {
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
		if level == "Error" && step.Rejection != "" && step.Code == fmt.Sprintf("mysql %d", code) && message == nativeDetail {
			// Only the exact error already attributed by the driver is expected.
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

// The original pinned-input gates and autonomous evaluation use the same
// catalog, write and readback checks. Preserve partial evidence on failure.
func (l crmLab) scenario(ctx context.Context, target bool, expected *crmCapture) (crmRunEvidence, error) {
	var run crmRunEvidence
	_, err := l.capture(ctx, target, func(s *nativeScratchSession, c crmCapture) error {
		run.Capture = c
		if expected != nil {
			if err := crmShape(*expected, c); err != nil {
				return &crmFinding{StageStructure, "catalog_difference", err.Error()}
			}
		}
		if !target {
			for i, table := range c.Tables {
				if err := c.checkCase(table, l.plan.cases[i]); err != nil {
					return err
				}
			}
		}
		read, cancel := s.operationContext(ctx)
		prior, err := crmSnapshot(read, s, c)
		cancel()
		if err != nil || len(prior) != 0 {
			return fmt.Errorf("initial state was not verified empty: %v", err)
		}
		for phase := range 4 {
			for k := range 15 {
				i := k
				if phase == 3 {
					i = 14 - k
				}
				stepCtx, cancel := s.operationContext(ctx)
				step, err := crmAct(stepCtx, s, c, i, phase, l.plan.cases[i].Steps[phase], "")
				if stepCtx.Err() != nil {
					err = stepCtx.Err()
				}
				cancel()
				run.Steps = append(run.Steps, step)
				if err != nil {
					return fmt.Errorf("%s phase %d %s: %w", step.Table, phase+1, step.Op, err)
				}
				expectedRows := 15
				if phase == 0 {
					expectedRows = k + 1
				}
				if phase == 3 {
					expectedRows = 14 - k
				}
				_, present := step.State[step.Table]
				if len(step.State) != expectedRows || present != (phase != 3) || phase == 1 && jsonDigest(prior[step.Table]) == jsonDigest(step.State[step.Table]) || phase == 2 && jsonDigest(step.State) != jsonDigest(prior) {
					return &crmFinding{StageBehavior, "unexpected_change", fmt.Sprintf("unexpected change or no-op on %s phase %d", step.Table, phase+1)}
				}
				prior = step.State
			}
			if phase == 1 {
				if err := l.checkEmails(ctx, s, &run, prior); err != nil {
					return err
				}
			}
		}
		return nil
	})
	return run, err
}

func (l crmLab) runScenario(t *testing.T, target bool, path string, expected *crmCapture) crmRunEvidence {
	t.Helper()
	run, err := l.scenario(t.Context(), target, expected)
	if err == nil {
		err = run.complete(l.cell.Source)
	}
	if err != nil {
		digest := fullSave(t, path+".partial.json", run)
		t.Fatalf("target=%t %v, partial=%s", target, err, digest)
	}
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
		if !src.stable(again) {
			t.Fatal("unstable source observations")
		}
		dst := l.runScenario(t, true, path+"_target", &src.Capture)
		replay := l.runScenario(t, true, path+"_target_repeat", &dst.Capture)
		if !dst.stable(replay) {
			t.Fatal("target replay changed observations")
		}
		crmScope(t, src.Capture, dst.Capture)
		matched, diffs := crmCompare(src.Steps, dst.Steps)
		t.Logf("source and target replay stable, matched=%d/60 different=%v email_checks=%d", matched, diffs, len(dst.EmailChecks))
		if matched != 60 {
			t.Error("full CRM behavior differed")
		}
	})
}
