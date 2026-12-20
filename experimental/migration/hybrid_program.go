package migration

// This file builds hybrid programs: SMT's deterministic program with some
// sites left to model-authored fragments (phase 3 of
// docs/hybrid-ai-migration-plan.md, "Design: fragments and composition").
//
// Every byte outside a gap site comes from the deterministic renderer, and
// every byte inside one is a fill that passed the fragment grammar
// (internal/ddl/fragment) for its gap kind, target and table. Composition is
// proved twice: the renderer run with the fills must produce exactly the
// skeleton with each placeholder replaced by its fill, statement by
// statement, and provenance records where every fill landed. The native
// scratch factory renders the program again from the catalog, names and
// fills, re-checking every fill, before any statement runs.
//
// Phase 3 admits two gap kinds end to end: a DEFAULT outside the numeric
// literal scope on a numeric column, and a CHECK outside the expression IR.
// In both cases the source expression itself must pass the same grammar in
// the source dialect, against the source table's columns, so the reference
// source copy can place it verbatim. Everything else stays a catalog gap.

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/johndauphine/smt/internal/ddl/fragment"
	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/expr"
	"github.com/johndauphine/smt/internal/logging"
)

// ProgramGap is one site a hybrid program leaves to a fragment, with the
// target context the grammar and the model need.
type ProgramGap struct {
	gaps.Gap
	// TargetTable and TargetSite are the physical target names of the
	// gap's table and of its column or constraint.
	TargetTable string `json:"target_table"`
	TargetSite  string `json:"target_site"`
	// TargetColumns are the physical names of every column of a check
	// gap's table, in catalog order: the only names its fragment may use.
	// A default gap has none: PostgreSQL and SQL Server refuse a column
	// reference in a column default, so it is excluded on every target.
	TargetColumns []string `json:"target_columns"`
}

// FillProvenance marks the bytes of one fill in a composed program: the
// statement's index, the fill's byte offset in that statement's text, and
// its length. Every model-authored byte lies inside one of these spans.
type FillProvenance struct {
	Gap       string `json:"gap"`
	Statement int    `json:"statement"`
	Offset    int    `json:"offset"`
	Length    int    `json:"length"`
}

// FragmentError reports a fill the fragment grammar refused. It carries the
// gap ID and the grammar's fixed code, never the fill's text, so it can go
// back to a model as a correction.
type FragmentError struct {
	Gap  string
	Code fragment.Code
}

func (e *FragmentError) Error() string {
	return fmt.Sprintf("fill for gap %s refused by the fragment grammar: %s", e.Gap, e.Code)
}

// hybridSite names one admitted gap site by kind and source names.
type hybridSite struct {
	kind        gaps.Kind
	table, site string
}

// hybridAdmission returns the sites a hybrid program may leave to
// fragments, or an error naming the first fact outside the hybrid scope.
//
//   - A column default outside the numeric literal scope is admitted on a
//     plain numeric column when its expression is outside the expression
//     IR (so the renderer leaves it as a gap) and passes the fragment
//     grammar in the source dialect.
//   - A check outside the expression IR is admitted when it passes the
//     grammar likewise. Checks inside the IR stay deterministic.
//   - Every catalog finding must be the numeric-scope finding of an
//     admitted default; any other finding still refuses the catalog.
func hybridAdmission(c Catalog) (map[hybridSite]bool, error) {
	source := driver.Canonicalize(c.Engine)
	admitted := map[hybridSite]bool{}
	for _, table := range c.Tables {
		for _, col := range table.ColumnFacts {
			// A typed default is either a literal or clock SMT renders, or a
			// catalog finding that refuses the catalog below.
			if _, typed := columnTypedShape(c.Engine, col); typed || !col.HasDefault || numericDefault(col.Default) {
				continue
			}
			if !numericType(col.NativeType) ||
				col.Identity != nil || col.Computed != "" || col.StoredComputed {
				return nil, fmt.Errorf("default on %q.%q is outside the hybrid scope", table.Name, col.Name)
			}
			if expr.Closed(expr.ParseDefault(col.Default, source)) {
				return nil, fmt.Errorf("default on %q.%q is inside the expression IR but outside the numeric scope", table.Name, col.Name)
			}
			if err := sourceFragment(source, gaps.Default, table, col.Default); err != nil {
				return nil, fmt.Errorf("default on %q.%q: %w", table.Name, col.Name, err)
			}
			admitted[hybridSite{gaps.Default, table.Name, col.Name}] = true
		}
		for _, obj := range table.Objects {
			if obj.Kind != CheckObject || !validText(obj.Definition) || expr.Closed(expr.ParseCheck(nativeCheckBody(source, obj.Definition), source)) {
				continue
			}
			if err := sourceFragment(source, gaps.Check, table, obj.Definition); err != nil {
				return nil, fmt.Errorf("check %q on %q: %w", obj.Name, table.Name, err)
			}
			admitted[hybridSite{gaps.Check, table.Name, obj.Name}] = true
		}
	}
	for _, finding := range append(slices.Clone(c.Gaps), assessFacts(c)...) {
		if finding.Reason == "default_expression_outside_numeric_scope" && admitted[hybridSite{gaps.Default, finding.Table, finding.Object}] {
			continue
		}
		return nil, fmt.Errorf("catalog fact %s on %q.%q is outside the hybrid scope", finding.Reason, finding.Table, finding.Object)
	}
	return admitted, nil
}

// sourceFragment checks a source expression against the fragment grammar
// in the source dialect. A check has the source table's columns in scope;
// a default has none (see gapColumns). Only the refusal code is reported.
func sourceFragment(source string, kind gaps.Kind, table Table, text string) error {
	err := fragment.Check(strings.TrimSpace(text), fragment.Context{Target: source, Kind: kind, Columns: gapColumns(kind, table.Columns)})
	var r *fragment.Refusal
	if errors.As(err, &r) {
		return fmt.Errorf("source expression is outside the fragment grammar (%s)", r.Code)
	}
	return err
}

// gapColumns returns the column names a fragment of the given kind may
// use: all of its table's for a check, none for a default. PostgreSQL and
// SQL Server refuse a column reference in a column default, and MySQL's
// ordering rules for one do not carry across engines, so a default that
// names a column stays outside the hybrid scope.
func gapColumns(kind gaps.Kind, columns []string) []string {
	if kind == gaps.Default {
		return nil
	}
	return columns
}

// renderHybridProgram renders catalog c for the target profile in hybrid
// mode. With nil fills it returns the skeleton: the statements with a
// placeholder at every gap site, and the gaps with their target context.
// A skeleton never executes. With fills it returns the composed program,
// which requires exactly one grammar-accepted fill per gap.
func renderHybridProgram(c Catalog, target EngineProfile, fills map[string]string) (deterministicProgram, error) {
	p, err := hybridProgram(c, target, fills)
	if err != nil {
		var refused *FragmentError
		if errors.As(err, &refused) {
			logging.Debug("hybrid program: fill for %s refused with %s", refused.Gap, refused.Code)
		} else {
			// Error text quotes catalog names with %q and never holds fills.
			logging.Debug("hybrid program refused: %v", err)
		}
		return deterministicProgram{}, err
	}
	logging.Debug("hybrid program: %s to %s, %d gaps, skeleton %t, %d statements", p.source, p.target, len(p.gaps), p.skeleton, len(p.statements))
	return p, nil
}

func hybridProgram(c Catalog, target EngineProfile, fills map[string]string) (deterministicProgram, error) {
	admitted, err := hybridAdmission(c)
	if err != nil {
		return deterministicProgram{}, err
	}
	sites, err := gaps.NewSites(nil)
	if err != nil {
		return deterministicProgram{}, err
	}
	skeleton, err := renderProgram(c, target, programMode{admitted: admitted, sites: sites})
	if err != nil {
		return deterministicProgram{}, err
	}
	recorded := sites.Gaps()
	// The renderer must leave open exactly the admitted sites: no more (a
	// gap the catalog did not admit) and no fewer (an admitted site the
	// renderer translated itself, which the structural gate would then
	// exempt without cause).
	if len(recorded) != len(admitted) {
		return deterministicProgram{}, fmt.Errorf("renderer left %d gaps for %d admitted sites", len(recorded), len(admitted))
	}
	names := NameMap{Names: skeleton.names}
	programGaps := make([]ProgramGap, 0, len(recorded))
	for _, g := range recorded {
		if !admitted[hybridSite{g.Kind, g.Table, g.Site()}] {
			return deterministicProgram{}, fmt.Errorf("renderer left an unadmitted %s gap on %q", g.Kind, g.Table)
		}
		pg, err := targetContext(c, names, g)
		if err != nil {
			return deterministicProgram{}, err
		}
		programGaps = append(programGaps, pg)
	}
	skeleton.hybrid, skeleton.gaps = true, programGaps
	if fills == nil {
		skeleton.skeleton = true
		return skeleton, nil
	}

	if len(fills) != len(programGaps) {
		return deterministicProgram{}, fmt.Errorf("%d fills for %d gaps", len(fills), len(programGaps))
	}
	for _, g := range programGaps {
		fill, ok := fills[g.ID]
		if !ok {
			return deterministicProgram{}, fmt.Errorf("gap %s has no fill", g.ID)
		}
		err := fragment.Check(fill, fragment.Context{Target: skeleton.target, Kind: g.Kind, Columns: g.TargetColumns})
		var r *fragment.Refusal
		if errors.As(err, &r) {
			return deterministicProgram{}, &FragmentError{Gap: g.ID, Code: r.Code}
		} else if err != nil {
			return deterministicProgram{}, err
		}
	}

	filledSites, err := gaps.NewSites(fills)
	if err != nil {
		return deterministicProgram{}, err
	}
	filled, err := renderProgram(c, target, programMode{admitted: admitted, sites: filledSites})
	if err != nil {
		return deterministicProgram{}, err
	}
	if unused := filledSites.Unused(); len(unused) != 0 {
		return deterministicProgram{}, fmt.Errorf("%d fills reached no gap site", len(unused))
	}
	if !slices.EqualFunc(filledSites.Gaps(), recorded, func(a, b gaps.Gap) bool {
		return a.ID == b.ID && a.Kind == b.Kind && a.Table == b.Table && a.Site() == b.Site() && a.SourceExpr == b.SourceExpr
	}) {
		return deterministicProgram{}, fmt.Errorf("filled render recorded different gaps from the skeleton")
	}
	composed, provenance, err := composeProgram(skeleton.statements, sites, fills)
	if err != nil {
		return deterministicProgram{}, err
	}
	if len(composed) != len(filled.statements) {
		return deterministicProgram{}, fmt.Errorf("filled render has %d statements, the skeleton %d", len(filled.statements), len(composed))
	}
	for i, sql := range composed {
		if filled.statements[i].sql != sql || filled.statements[i].kind != skeleton.statements[i].kind {
			return deterministicProgram{}, fmt.Errorf("filled render differs from the composed skeleton at statement %d", i+1)
		}
	}
	// The package's own reference composition must agree too.
	if reference, err := sites.Compose(skeleton.script(), fills); err != nil || reference != filled.script() {
		return deterministicProgram{}, fmt.Errorf("filled render differs from the reference composition")
	}
	filled.hybrid, filled.gaps, filled.fills, filled.provenance = true, programGaps, maps.Clone(fills), provenance
	return filled, nil
}

// targetContext adds the physical target names a gap's fragment works
// with: its table, its column or constraint, and the columns its fragment
// may use (every column of its table for a check, none for a default).
func targetContext(c Catalog, names NameMap, g gaps.Gap) (ProgramGap, error) {
	table, ok := c.table(g.Table)
	if !ok {
		return ProgramGap{}, fmt.Errorf("gap on unknown table %q", g.Table)
	}
	pg := ProgramGap{Gap: g}
	pg.TargetTable, ok = names.lookup("table", g.Table, g.Table)
	siteKind := "column"
	if g.Kind == gaps.Check {
		siteKind = "constraint"
	}
	site, siteOK := names.lookup(siteKind, g.Table, g.Site())
	if !ok || !siteOK {
		return ProgramGap{}, fmt.Errorf("gap on %q has no name binding", g.Table)
	}
	pg.TargetSite = site
	for _, col := range gapColumns(g.Kind, table.Columns) {
		physical, ok := names.lookup("column", g.Table, col)
		if !ok {
			return ProgramGap{}, fmt.Errorf("column %q.%q has no name binding", g.Table, col)
		}
		pg.TargetColumns = append(pg.TargetColumns, physical)
	}
	return pg, nil
}

// composeProgram replaces each placeholder in the skeleton's statements
// with its fill and records where every fill landed. Each gap must occur
// exactly once in the whole program.
func composeProgram(statements []programStatement, sites *gaps.Sites, fills map[string]string) ([]string, []FillProvenance, error) {
	prefix := strings.TrimSuffix(sites.Placeholder(""), ">>")
	seen := map[string]bool{}
	var out []string
	var provenance []FillProvenance
	for i, s := range statements {
		var b strings.Builder
		rest := s.sql
		for {
			k := strings.Index(rest, prefix)
			if k < 0 {
				b.WriteString(rest)
				break
			}
			b.WriteString(rest[:k])
			rest = rest[k+len(prefix):]
			end := strings.Index(rest, ">>")
			if end < 0 {
				return nil, nil, fmt.Errorf("statement %d holds an unterminated placeholder", i+1)
			}
			id := rest[:end]
			rest = rest[end+len(">>"):]
			fill, ok := fills[id]
			if !ok || seen[id] {
				return nil, nil, fmt.Errorf("statement %d holds an unknown or repeated gap", i+1)
			}
			seen[id] = true
			provenance = append(provenance, FillProvenance{Gap: id, Statement: i, Offset: b.Len(), Length: len(fill)})
			b.WriteString(fill)
		}
		out = append(out, b.String())
	}
	if len(seen) != len(fills) {
		return nil, nil, fmt.Errorf("%d gaps are missing from the skeleton", len(fills)-len(seen))
	}
	return out, provenance, nil
}

// rerender renders p again from the catalog and target profile it claims,
// the way it was first rendered: the deterministic path, or the hybrid
// path with p's own fills, which re-checks every fill. A skeleton is never
// rendered for execution.
func (p deterministicProgram) rerender(c Catalog, target EngineProfile) (deterministicProgram, error) {
	if !p.hybrid {
		return renderDeterministicProgram(c, target)
	}
	if p.skeleton || p.fills == nil {
		return deterministicProgram{}, fmt.Errorf("a hybrid skeleton does not execute")
	}
	return renderHybridProgram(c, target, p.fills)
}

// sameProgram reports whether two renders hold the same bytes, names,
// gaps and provenance.
func sameProgram(a, b deterministicProgram) bool {
	return a.target == b.target && a.script() == b.script() && a.hybrid == b.hybrid && a.skeleton == b.skeleton &&
		slices.Equal(a.names, b.names) && slices.Equal(a.provenance, b.provenance) && maps.Equal(a.fills, b.fills) &&
		slices.EqualFunc(a.gaps, b.gaps, func(x, y ProgramGap) bool {
			return x.ID == y.ID && x.TargetTable == y.TargetTable && x.TargetSite == y.TargetSite && slices.Equal(x.TargetColumns, y.TargetColumns)
		})
}
