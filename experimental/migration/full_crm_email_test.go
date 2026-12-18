//go:build smt_scratch_integration

package migration

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// Only the pinned PostgreSQL source defines these two CHECKs. Use the
// source to select probes even when the target has weakened its predicates.
type crmEmailProbe struct {
	table, constraint, label, value string
}

const crmLastPositiveUpdate = crmActionCount/2 - 1

func crmEmailProbes(source string) []crmEmailProbe {
	if source != "postgres" {
		return nil
	}
	var probes []crmEmailProbe
	for _, field := range []struct{ table, constraint string }{
		{"employees", "chk_emp_email"}, {"customers", "chk_cust_email"},
	} {
		for _, sample := range []struct{ label, value string }{
			{"space", "a b@example.com"},
			{"horizontal tab", "a\tb@example.com"},
			{"line feed", "a\nb@example.com"},
			{"vertical tab", "a\vb@example.com"},
			{"form feed", "a\fb@example.com"},
			{"carriage return", "a\rb@example.com"},
			{"missing @", "abexample.com"},
			{"multiple @", "ab@@example.com"},
			{"missing dot", "ab@examplecom"},
			{"empty local part", "@example.com"},
			{"empty domain before dot", "ab@.com"},
			{"empty suffix", "ab@example."},
		} {
			probes = append(probes, crmEmailProbe{field.table, field.constraint, sample.label, sample.value})
		}
	}
	return probes
}

// SQL Server shares 547 between foreign keys and checks. Require the
// CHECK label and the exact physical name from this table's catalog.
func crmNamedCheck(engine string, table Table, check string, r nativeRejection) bool {
	for _, object := range table.Objects {
		if object.Kind != CheckObject || !strings.EqualFold(object.Name, check) || !matchesNativeObject(table.Name, object.Name, r, false) {
			continue
		}
		switch engine {
		case "postgres":
			return r.category == RejectCheck && r.detail == table.Name
		case "mysql":
			return r.category == RejectCheck
		case "mssql":
			return r.constraintOnly && strings.Contains(r.detail, `CHECK constraint "`+object.Name+`"`)
		}
	}
	return false
}

func (p crmEmailProbe) verify(engine string, step crmStep, prior string) error {
	if step.Table != p.table || step.Op != Update || step.Phase != 1 || step.Probe != p.label || step.State[p.table] == nil {
		return fmt.Errorf("incomplete email observation on %s", p.table)
	}
	if step.Rejection == "" && step.Code == "" && step.Affected == 1 && step.State[p.table]["email"] == p.value {
		return &crmFinding{StageBehavior, "email_check_difference", fmt.Sprintf("%s.%s accepted an email with %s", p.table, p.constraint, p.label)}
	}
	code := map[string]string{"postgres": "postgres 23514", "mssql": "mssql 547", "mysql": "mysql 3819"}[engine]
	if step.Affected != 0 || step.Rejection != "check:"+p.constraint || code == "" || step.Code != code || jsonDigest(step.State) != prior {
		return fmt.Errorf("unconfirmed email rejection or changed state on %s", p.table)
	}
	return nil
}

// Run after the positive updates, when every row exists. Reuse each
// frozen primary key and bind the probe as text through the normal writer.
func (l crmLab) checkEmails(ctx context.Context, s *nativeScratchSession, run *crmRunEvidence, prior crmState) error {
	before := jsonDigest(prior)
	for _, p := range crmEmailProbes(l.cell.Source) {
		i := slices.IndexFunc(run.Capture.Tables, func(t Table) bool { return t.Name == p.table })
		if i < 0 || prior[p.table] == nil {
			return fmt.Errorf("missing email probe row on %s", p.table)
		}
		action := Action{Op: Update, Table: p.table, Where: l.plan.cases[i].Steps[1].Where,
			Values: map[string]Value{"email": {Kind: Text, Text: p.value}}}
		stepCtx, cancel := s.operationContext(ctx)
		step, err := crmAct(stepCtx, s, run.Capture, i, 1, action, p.constraint)
		if stepCtx.Err() != nil {
			err = stepCtx.Err()
		}
		cancel()
		step.Probe = p.label
		run.EmailChecks = append(run.EmailChecks, step)
		if err != nil {
			return fmt.Errorf("%s email probe %s: %w", p.table, p.label, err)
		}
		if err := p.verify(run.Capture.Engine, step, before); err != nil {
			return err
		}
	}
	return nil
}

// Each engine must reject the same probes for the same logical reason and
// retain its post-update state. crmCompare compares those states across engines.
func (r crmRunEvidence) complete(source string) error {
	probes := crmEmailProbes(source)
	if len(r.Steps) != crmActionCount || len(r.EmailChecks) != len(probes) {
		return fmt.Errorf("incomplete observations")
	}
	prior := jsonDigest(r.Steps[crmLastPositiveUpdate].State)
	for i, p := range probes {
		if err := p.verify(r.Capture.Engine, r.EmailChecks[i], prior); err != nil {
			return err
		}
	}
	return nil
}
