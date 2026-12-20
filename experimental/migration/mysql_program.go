// Hybrid scratch programs can require an engine-specific statement order
// and layout. Never change the deterministic verification or whole-script
// paths, nor the set of statements and fragment sites admitted upstream.
package migration

import (
	"fmt"

	"github.com/johndauphine/smt/internal/ddl"
	"github.com/johndauphine/smt/internal/logging"
)

// Only engines with a special scratch layout need an adapter.
var hybridLayouts = map[string]func(ddl.Renderer, deterministicProgram) ([]programStatement, error){
	"mysql": mysqlHybridLayout,
}

// mysqlHybridLayout keeps the builder free of ALTER. The renderer places
// the checked foreign keys and checks inline. Each parent's unique indexes
// must exist before any child can reference them. programOrder has already
// refused cycles, and cleanup uses its reverse.
func mysqlHybridLayout(renderer ddl.Renderer, p deterministicProgram) ([]programStatement, error) {
	type group struct {
		create  programStatement
		adds    []string
		indexes []programStatement
	}
	tables := make(map[string]*group, len(p.order))
	for _, s := range p.statements {
		g := tables[s.table]
		if g == nil {
			g = &group{}
			tables[s.table] = g
		}
		switch s.kind {
		case programTable:
			if g.create.sql != "" {
				return nil, fmt.Errorf("duplicate MySQL table in hybrid program")
			}
			g.create = s
		case programForeign, programCheck:
			g.adds = append(g.adds, s.sql)
		case programIndex:
			g.indexes = append(g.indexes, s)
		default:
			return nil, fmt.Errorf("unsupported MySQL hybrid statement")
		}
	}
	out := make([]programStatement, 0, len(p.statements))
	for _, name := range p.order {
		g := tables[name]
		if g == nil || g.create.sql == "" {
			return nil, fmt.Errorf("missing MySQL hybrid table")
		}
		sql, err := renderer.InlineMySQLConstraints(name, g.create.sql, g.adds)
		if err != nil {
			return nil, err
		}
		g.create.sql = sql
		if err := checkProgramStatement(p.target, g.create); err != nil {
			return nil, err
		}
		out = append(out, g.create)
		out = append(out, g.indexes...)
		delete(tables, name)
	}
	if len(tables) != 0 {
		return nil, fmt.Errorf("MySQL hybrid order omits a table")
	}
	logging.Debug("MySQL hybrid render: %d inline constraints across %d tables", len(p.statements)-len(out), len(p.order))
	return out, nil
}
