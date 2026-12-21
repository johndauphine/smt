package migration

import (
	"fmt"
	"regexp"
	"slices"
)

// An email control is derived before any database observation. The source
// must accept the original insert and attribute the mutated write to this
// exact CHECK. These controls never contribute to the author's score.
type emailControl struct {
	test     Case
	positive string
	step     int
	want     Reason
}

var emailSeed = regexp.MustCompile(emailRegex)

// emailControls checks the proposed positive setup before freezing and
// reconstructs the same controls when authenticating the saved suite.
func emailControls(c Catalog, scope []Operation, cases []Case) ([]emailControl, TestFeedback) {
	if c.Engine != "postgres" || !slices.Contains(scope, Insert) {
		return nil, TestFeedback{}
	}
	var out []emailControl
	for _, table := range c.Tables {
		for _, obj := range table.Objects {
			if obj.Kind != CheckObject {
				continue
			}
			column, kind := nativeTextCheck(c.Engine, obj.Definition)
			if kind != "email" {
				continue
			}
			base, step, ok := emailSetup(cases, table.Name, column)
			if !ok {
				return nil, TestFeedback{Issue: "email_control_setup_missing", Table: table.Name, Column: column, Operation: Insert}
			}
			for _, invalid := range []string{"a@@b.co", "a@bxc", "a@b c.d"} {
				probe := cloneCase(base)
				probe.ID = fmt.Sprintf("smt_email_%d", len(out)+1)
				probe.Steps[len(probe.Steps)-1].Values[column] = Value{Kind: Text, Text: invalid}
				if len(out) == maxCases || !validCase(probe, c, scope) {
					return nil, TestFeedback{Issue: "email_control_outside_scope", Table: table.Name, Column: column, Operation: Insert}
				}
				out = append(out, emailControl{probe, base.ID, step, Reason{RejectCheck, table.Name, obj.Name}})
			}
		}
	}
	return out, TestFeedback{}
}

// Keep the transitive producer inserts of a connected proposal. Independent
// cases already fit the step bound and can include literal foreign keys.
func emailSetup(cases []Case, table, column string) (Case, int, bool) {
	for _, test := range cases {
		for i, insert := range test.Steps {
			value := insert.Values[column]
			if insert.Op != Insert || insert.Table != table || value.Kind != Text || !emailSeed.MatchString(value.Text) {
				continue
			}
			if !connected(test) {
				return Case{ID: test.ID, Steps: test.Steps[:i+1]}, i + 1, true
			}
			base := Case{ID: test.ID}
			needed := map[string]bool{table: true}
			for j := i; j >= 0; j-- {
				action := test.Steps[j]
				if !needed[action.Table] {
					continue
				}
				base.Steps = append(base.Steps, action)
				for _, field := range action.Values {
					if field.Kind == Reference {
						needed[field.From] = true
					}
				}
			}
			slices.Reverse(base.Steps)
			return base, i + 1, true
		}
	}
	return Case{}, 0, false
}

// Re-derive the controls for saved evidence too. A rejected setup, a
// different constraint or two databases accepting bad addresses cannot pass.
func emailEvidence(b Bundle) bool {
	if !b.Hybrid || b.Catalog.Engine != "postgres" {
		return true
	}
	var proposed []Case
	for _, test := range b.Tests {
		if !test.Control {
			proposed = append(proposed, test.Case)
		}
	}
	controls, finding := emailControls(b.Catalog, b.Report.Required, proposed)
	if finding.Issue != "" || len(b.Tests) != len(b.Source) || len(controls) > len(b.Tests) {
		return false
	}
	for i, control := range controls {
		index := len(b.Tests) - len(controls) + i
		test, ref := b.Tests[index], b.Source[index]
		if !test.Control || test.Case.ID != control.test.ID || test.Digest != jsonDigest(control.test.Steps) || ref.Issue != "" {
			return false
		}
		pos := slices.IndexFunc(proposed, func(c Case) bool { return c.ID == control.positive })
		if pos < 0 || b.Source[pos].Issue != "" || len(b.Source[pos].First) < control.step || b.Source[pos].First[control.step-1].Kind != Accepted {
			return false
		}
		for _, run := range [][]StepObservation{ref.First, ref.Second} {
			if len(run) != len(control.test.Steps) {
				return false
			}
			last := run[len(run)-1]
			if last.Kind != Rejected || last.Reason == nil || *last.Reason != control.want {
				return false
			}
		}
	}
	return true
}
