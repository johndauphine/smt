package migration

import (
	"fmt"
	"slices"
	"strings"
)

// A connected scenario avoids repeating an arbitrarily deep chain of parent
// setup steps in each case. The model supplies every action and operand.
// Only the execution order is derived here, before freezing and translation.
const connectedID = "connected_writes"
const connectedInsertID = "connected_inserts"

const connectedIntro = `Return raw JSON only: {"cases":[{"id":"example_case","steps":[...]}]}. Generate ONE connected scenario as exactly one case per source table, each with a unique short lowercase id matching [a-z][a-z0-9_]{0,63}. Each case uses the exact same source table throughout. No SQL or expected results. Each step has "op" and "table".
`
const connectedInserts = `Each case contains exactly one insert with "values" for a representative row. Omit generated identity and computed fields. Supply required values, exercise optional fields, and respect keys, checks and precision. Use {"from":"parent_table","column":"parent_column"} to bind foreign keys to the inserted parent. Use ordinary decimal JSON numbers without exponent for numeric fields. SMT schedules the inserts in dependency order. Do not duplicate setup. Keep the full reply under 64 KiB.`
const connectedInstructions = `Each case contains the following steps in order:
1. "insert" with "values" for one representative row. Include all ordinary required fields without defaults. Omit generated identity and computed columns. Exercise optional fields. Supply realistic values satisfying all keys, checks, lengths and precision.
2. "update" with "values" changing a writable non-key column to a genuinely different valid value.
3. If a required writable non-primary-key column exists, include a second "update" assigning exactly one such column null to probe rejection. Otherwise omit this step.
4. "delete" without values.
Every update and delete must have "where" containing exactly all primary key columns of this table. Each key value must be {"from":"exact_table","column":"exact_key"} referencing this table's own inserted row. Use the same reference format to bind each foreign key to the corresponding parent row on insert. Never guess generated keys. Use ordinary decimal JSON numbers without exponent for numeric fields, or {"bind":"int64","value":"9007199254740993"} for large integers.
The cases share ONE database. SMT schedules all inserts in dependency order, then valid updates, required-field probes and deletes in reverse dependency order. Do not duplicate parent setup. Keep the full reply under 64 KiB. Table order and eligible null probes follow.
`

type connectedTable struct {
	name                   string
	insertsOnly            bool
	keys, writable, probes []string
	cascadeColumns         []string
}

// Retain independent short cases for small schemas, partial scopes and
// schemas without a stable selector or a column that can be changed.
func connectedLayout(c Catalog, scope []Operation) []connectedTable {
	insertsOnly := len(scope) == 1 && scope[0] == Insert
	if c.Version != CatalogVersion || len(c.Tables) <= maxSteps || len(c.Tables) > maxCases || (!insertsOnly && len(untested(scope)) != 0) {
		return nil
	}
	deps := map[string][]string{}
	byName := map[string]connectedTable{}
	for _, t := range c.Tables {
		plan := connectedTable{name: t.Name, insertsOnly: insertsOnly}
		for _, obj := range t.Objects {
			switch obj.Kind {
			case PrimaryObject:
				plan.keys = obj.Columns
			case ForeignObject:
				deps[t.Name] = append(deps[t.Name], obj.RefTable)
				if obj.OnUpdate == "CASCADE" || obj.OnUpdate == "SET NULL" || obj.OnUpdate == "SET DEFAULT" {
					plan.cascadeColumns = append(plan.cascadeColumns, obj.Columns...)
				}
			}
		}
		if !insertsOnly && len(plan.keys) == 0 {
			return nil
		}
		for _, col := range t.ColumnFacts {
			if col.Identity != nil || col.Computed != "" || slices.Contains(plan.keys, col.Name) {
				continue
			}
			plan.writable = append(plan.writable, col.Name)
			if !col.Nullable {
				plan.probes = append(plan.probes, col.Name)
			}
		}
		if !insertsOnly && len(plan.writable) == 0 {
			return nil
		}
		byName[t.Name] = plan
	}
	order, err := dependencyOrder(catalogTableNames(c), func(name string) []string { return deps[name] })
	if err != nil {
		return nil
	}
	layout := make([]connectedTable, 0, len(order))
	for _, name := range order {
		layout = append(layout, byName[name])
	}
	return layout
}

func connectedPrompt(layout []connectedTable) string {
	var b strings.Builder
	if len(layout) > 0 && layout[0].insertsOnly {
		return connectedIntro + connectedInserts
	}
	b.WriteString(connectedIntro + connectedInstructions)
	for _, t := range layout {
		if len(t.probes) == 0 {
			fmt.Fprintf(&b, "%q primary key %q, omit the null probe.\n", t.name, t.keys)
		} else {
			fmt.Fprintf(&b, "%q primary key %q, choose one null probe from %q.\n", t.name, t.keys, t.probes)
		}
	}
	return b.String()
}

func (t connectedTable) ops() []Operation {
	if t.insertsOnly {
		return []Operation{Insert}
	}
	if len(t.probes) > 0 {
		return []Operation{Insert, Update, Update, Delete}
	}
	return []Operation{Insert, Update, Delete}
}

func (t connectedTable) check(a Action, i int) TestFeedback {
	f := TestFeedback{Table: t.name, Step: i + 1, Operation: t.ops()[i]}
	if a.Table != t.name || a.Op != f.Operation {
		f.Issue = "expected_single_table_insert_update_optional_null_probe_delete"
	} else if a.Op != Insert {
		if len(a.Where) != len(t.keys) {
			f.Issue = "predicate_requires_all_primary_key_references"
			return f
		}
		for _, col := range t.keys {
			if a.Where[col] != (Value{Kind: Reference, From: t.name, Column: col}) {
				f.Issue, f.Column = "reference_own_inserted_primary_key", col
				return f
			}
		}
		if a.Op == Update {
			if i == 2 {
				if len(a.Values) != 1 {
					f.Issue = "expected_one_required_null_probe"
					return f
				}
				for col, v := range a.Values {
					if !slices.Contains(t.probes, col) || v.Kind != Null {
						f.Issue = "expected_one_required_null_probe"
					}
				}
			} else {
				for col, v := range a.Values {
					if !slices.Contains(t.writable, col) || (slices.Contains(t.probes, col) && v.Kind == Null) {
						f.Issue = "change_writable_non_key_column"
					}
				}
			}
		}
	}
	return f
}

// Catch obvious no-ops while the author can still replace the proposal.
// If a parent update could already have changed a value, leave the decision
// to the actual source observation. No frozen case is rewritten here.
func (t connectedTable) repeatsInsert(insert, update Action) bool {
	for col, v := range update.Values {
		if slices.Contains(t.cascadeColumns, col) {
			return false
		}
		if v == (Value{Kind: Reference, From: t.name, Column: col}) {
			continue
		}
		initial, ok := insert.Values[col]
		if !ok {
			return false
		}
		if initial == v {
			continue
		}
		if (v.Kind == Number || v.Kind == Int64) && (initial.Kind == Number || initial.Kind == Int64) && canonicalNumber(v.Text) == canonicalNumber(initial.Text) {
			continue
		}
		return false
	}
	return len(update.Values) > 0
}

// The small per-table wire format stays bounded by maxSteps. Only this
// catalog-derived composition can exceed that bound in the frozen program.
func connectCases(cases []Case, layout []connectedTable) (Case, TestFeedback) {
	ids := map[string]bool{}
	byName := map[string][]Action{}
	for i, c := range cases {
		if len(c.Steps) == 0 || !caseIDPattern.MatchString(c.ID) || ids[c.ID] || byName[c.Steps[0].Table] != nil {
			return Case{}, TestFeedback{Issue: "expected_one_unique_case_per_table", CasePosition: i + 1}
		}
		ids[c.ID] = true
		byName[c.Steps[0].Table] = c.Steps
	}
	combined := Case{ID: connectedID}
	var updates, probes, deletes []Action
	for _, t := range layout {
		steps := byName[t.name]
		if t.insertsOnly && len(steps) != 1 {
			return Case{}, TestFeedback{Issue: "expected_one_insert_per_table", Table: t.name}
		}
		if len(steps) != len(t.ops()) {
			return Case{}, TestFeedback{Issue: "expected_insert_update_optional_null_probe_delete", Table: t.name}
		}
		for i, a := range steps {
			if f := t.check(a, i); f.Issue != "" {
				return Case{}, f
			}
		}
		combined.Steps = append(combined.Steps, steps[0])
		if t.insertsOnly {
			combined.ID = connectedInsertID
			continue
		}
		if t.repeatsInsert(steps[0], steps[1]) {
			return Case{}, TestFeedback{Issue: "update_repeats_inserted_values", Table: t.name, Step: 2, Operation: Update}
		}
		updates = append(updates, steps[1])
		if len(steps) == 4 {
			probes = append(probes, steps[2])
		}
		deletes = append(deletes, steps[len(steps)-1])
	}
	if len(cases) != len(layout) {
		return Case{}, TestFeedback{Issue: "expected_one_unique_case_per_table"}
	}
	slices.Reverse(deletes)
	combined.Steps = append(combined.Steps, updates...)
	combined.Steps = append(combined.Steps, probes...)
	combined.Steps = append(combined.Steps, deletes...)
	return combined, TestFeedback{}
}

func connected(c Case) bool {
	return (c.ID == connectedID || c.ID == connectedInsertID) && len(c.Steps) > maxSteps
}

// Recheck the phase boundaries and keys on compilation and replay. Only
// the independent prefix rehearsal may omit the final operation.
func validConnected(c Case, layout []connectedTable, allowPrefix bool) bool {
	if !connected(c) || len(layout) == 0 {
		return false
	}
	step := 0
	consume := func(t connectedTable, idx int) bool {
		if step >= len(c.Steps) || t.check(c.Steps[step], idx).Issue != "" {
			return false
		}
		step++
		return true
	}
	if layout[0].insertsOnly {
		if c.ID != connectedInsertID {
			return false
		}
		for i, t := range layout {
			if allowPrefix && i == len(layout)-1 && step == len(c.Steps) {
				return true
			}
			if !consume(t, 0) {
				return false
			}
		}
		return step == len(c.Steps)
	}
	if c.ID != connectedID {
		return false
	}
	for phase := 0; phase < 3; phase++ {
		for _, t := range layout {
			if phase == 2 && len(t.probes) == 0 {
				continue
			}
			if !consume(t, phase) {
				return false
			}
		}
	}
	for i := len(layout) - 1; i >= 0; i-- {
		if allowPrefix && i == 0 && step == len(c.Steps) {
			return true
		}
		if !consume(layout[i], len(layout[i].ops())-1) {
			return false
		}
	}
	return step == len(c.Steps)
}

func nullProbe(c Case, i int) bool {
	if !connected(c) || i < 0 || i >= len(c.Steps) {
		return false
	}
	a := c.Steps[i]
	if a.Op != Update || len(a.Values) != 1 {
		return false
	}
	// A positive update may clear a nullable field. Only the phase after
	// the N inserts and N valid updates contains rejection probes.
	n := 0
	for n < len(c.Steps) && c.Steps[n].Op == Insert {
		n++
	}
	return i >= 2*n && a.Values[sortedKeys(a.Values)[0]].Kind == Null
}

// Verify each source effect before using the sequence as a reference.
// A correct rejection does not end a connected scenario.
func connectedReferenceIssue(c Case, steps []StepObservation) string {
	if len(steps) != len(c.Steps) {
		return "source_setup_rejected"
	}
	for i, ob := range steps {
		a := c.Steps[i]
		if ob.Affected == nil {
			return "source_observation_incomplete"
		}
		if nullProbe(c, i) {
			col := sortedKeys(a.Values)[0]
			if i == 0 || ob.Kind != Rejected || *ob.Affected != 0 || ob.Reason == nil || *ob.Reason != (Reason{RejectNull, a.Table, col}) || jsonDigest(steps[i-1].Tables) != jsonDigest(ob.Tables) {
				return "source_null_probe_unconfirmed"
			}
			continue
		}
		if ob.Kind != Accepted || *ob.Affected != 1 {
			return "source_direct_write_unconfirmed"
		}
		if a.Op == Delete && rowCount(ob.Tables, a.Table) != 0 {
			return "source_delete_unconfirmed"
		}
		if a.Op == Update {
			if i == 0 || rowCount(ob.Tables, a.Table) != 1 {
				return "source_update_unconfirmed"
			}
			prior := steps[i-1].Tables
			for k, t := range ob.Tables {
				if t.Table == a.Table && (k >= len(prior) || prior[k].Table != t.Table || jsonDigest(t.Rows) == jsonDigest(prior[k].Rows)) {
					return "source_update_unchanged"
				}
			}
		}
	}
	return ""
}
