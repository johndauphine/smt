package driver

import (
	"fmt"
	"strings"
)

// cascadeEdge is one foreign key whose referential action propagates a
// change from the referenced (parent) table to the referencing (child) table.
type cascadeEdge struct {
	child string // lower-cased referencing table
	table string // referencing table as the source names it
	fk    string // foreign key name as the source names it
}

// propagates reports whether a referential action makes SQL Server change
// rows in the referencing table. NO ACTION and RESTRICT only refuse the
// parent change, so they never form a cascade path.
func propagates(action string) bool {
	switch strings.ToUpper(strings.Join(strings.Fields(action), " ")) {
	case "CASCADE", "SET NULL", "SET DEFAULT":
		return true
	}
	return false
}

// CheckSQLServerCascadePaths refuses a schema whose foreign keys SQL Server
// would reject with "may cause cycles or multiple cascade paths" (error
// 1785, reported to the client as 1750 "could not create constraint").
//
// SQL Server allows at most one cascading path between any two tables and no
// cascading cycle, a cascading self-reference included. Other engines allow
// both, so a schema such as Sakila (film references language twice, both ON
// UPDATE CASCADE) renders cleanly yet fails late, mid-apply, on SQL Server.
// This check runs before any DDL is emitted and names the foreign keys, so
// the operator can change one action to NO ACTION in the source or exclude a
// table.
//
// ON DELETE and ON UPDATE are checked as separate graphs: a path that
// cascades deletes and a second path that cascades only updates do not
// collide. The check is a no-op for targets other than SQL Server. Tables
// are assumed to be within a single schema; names match case-insensitively,
// as they do on SQL Server's default collation (a case-sensitive collation
// holding both Foo and foo would be checked as one table). A key whose
// parent is not among the given tables is skipped: SMT does not create that
// parent, so the key cannot form a path within the migrated set.
func CheckSQLServerCascadePaths(dbType string, tables []Table) error {
	if !isMSSQLDialect(Canonicalize(dbType)) && !isMSSQLDialect(dbType) {
		return nil
	}
	for _, action := range []string{"DELETE", "UPDATE"} {
		if err := checkCascadeGraph(action, tables); err != nil {
			return err
		}
	}
	return nil
}

// checkCascadeGraph builds the parent→child graph for one action (DELETE or
// UPDATE) and returns an error for the first cycle or duplicate path found.
// Tables and foreign keys are visited in source order, so the error is
// deterministic.
func checkCascadeGraph(action string, tables []Table) error {
	known := make(map[string]bool, len(tables))
	for _, t := range tables {
		known[strings.ToLower(t.Name)] = true
	}
	edges := make(map[string][]cascadeEdge)
	var parents []string // parents in first-seen order, for determinism
	for _, t := range tables {
		for _, fk := range t.ForeignKeys {
			rule := fk.OnDelete
			if action == "UPDATE" {
				rule = fk.OnUpdate
			}
			if !propagates(rule) {
				continue
			}
			parent := strings.ToLower(fk.RefTable)
			if !known[parent] {
				continue
			}
			if _, seen := edges[parent]; !seen {
				parents = append(parents, parent)
			}
			edges[parent] = append(edges[parent], cascadeEdge{child: strings.ToLower(t.Name), table: t.Name, fk: fk.Name})
		}
	}

	// From each parent, walk every cascading edge. In an acyclic graph a
	// table reached twice is reached by two distinct paths; a table that is
	// already on the current path closes a cycle.
	for _, start := range parents {
		reachedBy := map[string]string{}       // child → foreign key that first reached it
		onPath := map[string]bool{start: true} // tables on the current DFS path
		var walk func(node string) error
		walk = func(node string) error {
			for _, e := range edges[node] {
				if onPath[e.child] {
					return fmt.Errorf("foreign key %q on table %q closes a cycle of ON %s actions (CASCADE, SET NULL or SET DEFAULT) starting at table %q, which SQL Server refuses; change one action in the cycle to NO ACTION", e.fk, e.table, action, start)
				}
				if first, ok := reachedBy[e.child]; ok {
					return fmt.Errorf("foreign keys %q and %q give table %q two ON %s cascade paths from table %q, which SQL Server refuses (multiple cascade paths); change one of them to ON %s NO ACTION", first, e.fk, e.table, action, start, action)
				}
				reachedBy[e.child] = e.fk
				onPath[e.child] = true
				if err := walk(e.child); err != nil {
					return err
				}
				onPath[e.child] = false
			}
			return nil
		}
		if err := walk(start); err != nil {
			return err
		}
	}
	return nil
}
