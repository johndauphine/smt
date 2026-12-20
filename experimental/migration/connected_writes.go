package migration

import (
	"fmt"
	"slices"
	"strings"
)

// MySQL BIGINT UNSIGNED exceeds int64 in general. A unit generator in an
// empty scratch table produces a small key. Only the row's own primary-key
// predicate can use it, and scratchArguments still range-checks the observed
// value before binding a signed parameter.
func ownGeneratedSelector(engine string, t Table, column string, v Value) bool {
	if engine != "mysql" || v != (Value{Kind: Reference, From: t.Name, Column: column}) {
		return false
	}
	f, ok := columnFact(t, column)
	if !ok || f.Identity == nil || !sharedColumnAllowed(engine, f, typedShape{}, false) {
		return false
	}
	n, err := numericColumnShape(engine, f)
	return err == nil && n.bits == 64 && n.unsigned && slices.ContainsFunc(t.Objects, func(o CatalogObject) bool {
		return o.Kind == PrimaryObject && slices.Contains(o.Columns, column)
	})
}

// Every connected update and delete uses the row's own key. Decide before
// calling the author whether the compiler can bind each component. In
// particular a MySQL projection of an offset timestamp needs a concrete
// instant at compile time, which an inserted-row reference cannot provide.
func sharedSelectorsAllowed(c Catalog, target string, layout []connectedTable) bool {
	for _, plan := range layout {
		t, _ := c.table(plan.name)
		for _, key := range plan.keys {
			ref := Value{Kind: Reference, From: t.Name, Column: key}
			f, _ := columnFact(t, key)
			shape, _ := columnTypedShape(c.Engine, f)
			if !sharedValueFits(shape, ref, target) ||
				!referenceTypeAllowed(c, t, key, ref) && !ownGeneratedSelector(c.Engine, t, key, ref) {
				return false
			}
		}
	}
	return len(layout) > 0
}

func hasAutomaticClocks(c Catalog) bool {
	for _, table := range c.Tables {
		for _, col := range table.ColumnFacts {
			if col.OnUpdateClock {
				return true
			}
		}
	}
	return false
}

func sharedMutationInstructions(c Catalog) string {
	var b strings.Builder
	b.WriteString(" For the connected write suite use all three operations. Keep any independent rejection cases insert-only. In a positive update choose a simple non-key field and change its value, observing all checks. ")
	for _, table := range c.Tables {
		for _, col := range table.ColumnFacts {
			if col.OnUpdateClock {
				fmt.Fprintf(&b, "For %q give %q explicit, DIFFERENT fixed local_timestamp values in both the insert and the positive update, in addition to changing an ordinary column in that update. ", table.Name, col.Name)
			}
		}
	}
	return b.String()
}

// Require real clock values before and after a positive update to a clock
// column. An implicit CURRENT_TIMESTAMP is not a reproducible input. For
// cross-engine writes this also prevents testing an automatic clock as if a
// target with only an insert default implemented its update behaviour.
func reviewMutationInputs(c Catalog, test Case, profile EngineProfile) TestFeedback {
	if !connected(test) || test.ID != connectedID {
		if profile.SharedWrites {
			for j, a := range test.Steps {
				if a.Op != Insert {
					return TestFeedback{Issue: "shared_mutation_requires_connected_case", Step: j + 1, Operation: a.Op}
				}
			}
		}
		return TestFeedback{}
	}
	inserts := map[string]map[string]Value{}
	for i, a := range test.Steps {
		if a.Op == Insert {
			inserts[a.Table] = a.Values
			continue
		}
		if a.Op != Update || nullProbe(test, i) {
			continue
		}
		t, _ := c.table(a.Table)
		for _, col := range t.ColumnFacts {
			next, set := a.Values[col.Name]
			if !(profile.SharedWrites && col.OnUpdateClock) && !(set && columnClockDefault(c.Engine, col)) {
				continue
			}
			prior := inserts[t.Name][col.Name]
			shape, _ := columnTypedShape(c.Engine, col)
			if prior.Kind != shape.kind || next.Kind != shape.kind || canonicalTyped(prior) == canonicalTyped(next) {
				return TestFeedback{Issue: "explicit_clock_change_required", Step: 2, Table: t.Name, Column: col.Name, Operation: Update}
			}
		}
	}
	return TestFeedback{}
}

// A connected write uses exactly one insert per table. Compare explicitly
// supplied clock values as actual data. Leave implicit, nondeterministic
// defaults masked. Derive this choice again for prefix rehearsals and replay.
func connectedClocks(c Catalog, test Case) map[[2]string]bool {
	if !connected(test) || test.ID != connectedID {
		return nil
	}
	exact := map[[2]string]bool{}
	for i, a := range test.Steps {
		if a.Op == Delete || nullProbe(test, i) {
			continue
		}
		t, _ := c.table(a.Table)
		for _, f := range t.ColumnFacts {
			if !columnClockDefault(c.Engine, f) {
				continue
			}
			key := [2]string{t.Name, f.Name}
			v, supplied := a.Values[f.Name]
			if a.Op == Insert {
				exact[key] = supplied && v.Kind != Null && v.Kind != Reference
			}
			if a.Op == Update && f.OnUpdateClock && !supplied {
				delete(exact, key)
			}
		}
	}
	return exact
}

// Check the assigned columns on the observed row. An unrelated trigger or
// generated value changing on its own cannot substantiate a direct update.
func assignmentChanged(a Action, before, after []TableSnapshot) bool {
	row := func(tables []TableSnapshot) map[string]Value {
		for _, t := range tables {
			if t.Table == a.Table && len(t.Rows) == 1 {
				return t.Rows[0]
			}
		}
		return nil
	}
	prev, next := row(before), row(after)
	for col := range a.Values {
		v, had := prev[col]
		w, have := next[col]
		if had && have && v != w {
			return true
		}
	}
	return false
}
