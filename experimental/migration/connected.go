package migration

import (
	"fmt"
	"slices"
	"strings"

	"github.com/johndauphine/smt/internal/logging"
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
2. "update" with "values" changing one or more of the table's listed update columns to a genuinely different valid value. Prefer a simple ordinary column. If changing a timestamp with a clock default, supply two different fixed timestamps in the insert and update. Never update a foreign key column: each parent has only one row.
3. If the table has a listed null probe, include a second "update" assigning exactly one of those columns JSON null to probe rejection. Prefer an ordinary required non-key column. Otherwise omit this step.
4. "delete" without values.
Every update and delete must have "where" containing exactly all primary key columns of this table. Each key value must be {"from":"exact_table","column":"exact_key"} referencing this table's own inserted row. Use the same reference format to bind each foreign key to the corresponding parent row on insert. Never guess generated keys. Use ordinary decimal JSON numbers without exponent for numeric fields, or {"bind":"int64","value":"9007199254740993"} for large integers.
The cases share ONE database. SMT schedules all inserts in dependency order, then valid updates, required-field probes and deletes in reverse dependency order. Do not duplicate parent setup. Keep the full reply under 64 KiB. If proposal_feedback reports connected_source_step_failed, the source refused that step of that table's case: choose different valid values for it. If feedback reports explicit_clock_change_required, supply distinct concrete clock values on insert and on positive update for the specified column. Table order, update columns and eligible null probes follow.
`

// connectedTable is one table's place in the connected scenario.
//
// writable holds every non-key column a frozen update may name, and
// probes the required ones a null probe may clear. changeable is the
// narrower set a new proposal's positive update may change: it leaves out
// foreign key columns, because each parent has only one row to point at,
// and columns another table references without ON UPDATE CASCADE, because
// the referencing child row still exists when the update runs.
type connectedTable struct {
	name                               string
	insertsOnly                        bool
	keys, writable, changeable, probes []string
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
	// referenced[table][column] marks a column a positive update must not
	// change because a foreign key reads it. Without ON UPDATE CASCADE the
	// change would orphan the child row. A cascade is safe only when it
	// lands on a plain child column: a cascade into the child's primary key
	// would move the row its later steps select, and one into a column
	// that is itself referenced would orphan the grandchild.
	keys, refBy := map[string][]string{}, map[string]map[string]bool{}
	for _, t := range c.Tables {
		for _, obj := range t.Objects {
			switch obj.Kind {
			case PrimaryObject:
				keys[t.Name] = obj.Columns
			case ForeignObject:
				if refBy[obj.RefTable] == nil {
					refBy[obj.RefTable] = map[string]bool{}
				}
				for _, col := range obj.RefColumns {
					refBy[obj.RefTable][col] = true
				}
			}
		}
	}
	referenced := map[string]map[string]bool{}
	for _, t := range c.Tables {
		for _, obj := range t.Objects {
			if obj.Kind != ForeignObject {
				continue
			}
			safe := obj.OnUpdate == "CASCADE"
			for _, col := range obj.Columns {
				if slices.Contains(keys[t.Name], col) || refBy[t.Name][col] {
					safe = false
				}
			}
			if safe {
				continue
			}
			if referenced[obj.RefTable] == nil {
				referenced[obj.RefTable] = map[string]bool{}
			}
			for _, col := range obj.RefColumns {
				referenced[obj.RefTable][col] = true
			}
		}
	}
	for _, t := range c.Tables {
		plan := connectedTable{name: t.Name, insertsOnly: insertsOnly}
		var links []string
		for _, obj := range t.Objects {
			switch obj.Kind {
			case PrimaryObject:
				plan.keys = obj.Columns
			case ForeignObject:
				deps[t.Name] = append(deps[t.Name], obj.RefTable)
				links = append(links, obj.Columns...)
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
			if !slices.Contains(links, col.Name) && !referenced[t.Name][col.Name] {
				plan.changeable = append(plan.changeable, col.Name)
			}
			if !col.Nullable {
				// Clearing a required foreign key is still a valid
				// rejection probe, so links stay probe candidates.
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

// proposalLayout is connectedLayout for a new proposal. It also requires a
// changeable column in every table: a link table, for example, has nothing a
// positive update can change, so a new run uses independent cases instead.
// Compilation and replay keep connectedLayout, which still accepts a frozen
// case from an earlier run that updated a now-unlisted column.
func proposalLayout(c Catalog, scope []Operation) []connectedTable {
	layout := connectedLayout(c, scope)
	for i, t := range layout {
		if !t.insertsOnly && len(t.changeable) == 0 {
			logging.Debug("connected layout: table %d has no changeable column", i+1)
			return nil
		}
	}
	return layout
}

func connectedPrompt(layout []connectedTable) string {
	var b strings.Builder
	if len(layout) > 0 && layout[0].insertsOnly {
		return connectedIntro + connectedInserts + connectedRejectionInstructions
	}
	b.WriteString(connectedIntro + connectedInstructions)
	for _, t := range layout {
		if len(t.probes) == 0 {
			fmt.Fprintf(&b, "%q primary key %q, update columns %q, omit the null probe.\n", t.name, t.keys, t.changeable)
		} else {
			fmt.Fprintf(&b, "%q primary key %q, update columns %q, choose one null probe from %q.\n", t.name, t.keys, t.changeable, t.probes)
		}
	}
	b.WriteString(connectedRejectionInstructions)
	b.WriteString(" The required null probes already test rejections. Prioritize independent rejection cases for the specific check gaps in the request. No additional null probes are needed.")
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

// changesOnly reports whether a proposed positive update names only the
// table's changeable columns. It applies to new proposals alone: a frozen
// case from an earlier run is checked by check, which still accepts any
// writable column, so recorded bundles replay as before.
func (t connectedTable) changesOnly(update Action) bool {
	for col := range update.Values {
		if !slices.Contains(t.changeable, col) {
			return false
		}
	}
	return true
}

// Catch obvious no-ops while the author can still replace the proposal.
// changesOnly has already confined the update to columns no foreign key
// cascades into, so the inserted values are the row's current values.
// No frozen case is rewritten here.
func (t connectedTable) repeatsInsert(insert, update Action) bool {
	for col, v := range update.Values {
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
		if !t.changesOnly(steps[1]) {
			return Case{}, TestFeedback{Issue: "update_outside_listed_columns", Table: t.name, Step: 2, Operation: Update}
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
	issue, _ := connectedStepIssue(c, steps)
	return issue
}

// connectedStepIssue is connectedReferenceIssue plus the zero-based index
// of the step that failed, or -1 when no single step is to blame.
func connectedStepIssue(c Case, steps []StepObservation) (string, int) {
	if len(steps) != len(c.Steps) {
		if n := len(steps); n > 0 && steps[n-1].Step >= 1 && steps[n-1].Step <= len(c.Steps) {
			// Observation stops at the rejected setup step.
			return "source_setup_rejected", steps[n-1].Step - 1
		}
		return "source_setup_rejected", -1
	}
	for i, ob := range steps {
		a := c.Steps[i]
		if ob.Affected == nil {
			// An incomplete observation is not the author's step.
			return "source_observation_incomplete", -1
		}
		if nullProbe(c, i) {
			col := sortedKeys(a.Values)[0]
			if i == 0 || ob.Kind != Rejected || *ob.Affected != 0 || ob.Reason == nil || *ob.Reason != (Reason{RejectNull, a.Table, col}) || jsonDigest(steps[i-1].Tables) != jsonDigest(ob.Tables) {
				return "source_null_probe_unconfirmed", i
			}
			continue
		}
		if ob.Kind != Accepted || *ob.Affected != 1 {
			return "source_direct_write_unconfirmed", i
		}
		if a.Op == Insert && rowCount(ob.Tables, a.Table) != 1 {
			return "source_insert_unconfirmed", i
		}
		if a.Op == Delete && (i == 0 || rowCount(steps[i-1].Tables, a.Table) != 1 || rowCount(ob.Tables, a.Table) != 0) {
			return "source_delete_unconfirmed", i
		}
		if a.Op == Update {
			if i == 0 || rowCount(ob.Tables, a.Table) != 1 {
				return "source_update_unconfirmed", i
			}
			if !assignmentChanged(a, steps[i-1].Tables, ob.Tables) {
				return "source_update_unchanged", i
			}
		}
	}
	return "", -1
}

// connectedRepairIssue is the one fixed code the test author sees when its
// connected scenario fails on the source. The author learns only which of
// its own steps failed, never what the source observed.
const connectedRepairIssue = "connected_source_step_failed"

// connectedRepair names the failing step of a connected reference as
// observation-free feedback: the table and operation the author chose, and
// the step's position within that table's own case. It reports false when
// the reference has no single failing step, such as disagreeing runs.
func connectedRepair(c Case, ref ReferenceResult, layout []connectedTable) (TestFeedback, bool) {
	if ref.Issue == "" {
		return TestFeedback{}, false
	}
	i := ref.repairStep - 1
	if i < 0 {
		if ref.Issue == "source_observation_incomplete" || ref.Issue == "source_observations_disagree" ||
			len(ref.First) == 0 || jsonDigest(ref.First) != jsonDigest(ref.Second) {
			return TestFeedback{}, false
		}
		_, i = connectedStepIssue(c, ref.First)
	}
	if i < 0 || i >= len(c.Steps) {
		return TestFeedback{}, false
	}
	a := c.Steps[i]
	position := 0
	for _, t := range layout {
		if t.name != a.Table {
			continue
		}
		switch {
		case a.Op == Insert:
			position = 1
		case nullProbe(c, i):
			position = 3
		case a.Op == Update:
			position = 2
		case a.Op == Delete:
			position = len(t.ops())
		}
	}
	if position == 0 {
		return TestFeedback{}, false
	}
	return TestFeedback{Issue: connectedRepairIssue, Table: a.Table, Step: position, Operation: a.Op}, true
}
