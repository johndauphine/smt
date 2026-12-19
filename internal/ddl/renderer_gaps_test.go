package ddl

// Tests for gap mode (WithGaps), phase 2 of the hybrid AI migration plan.
// They pin four properties on every target that supports gaps:
//   - with no gap sites, gap mode renders byte-identically to strict mode,
//     which is itself byte-identical to the default renderer;
//   - each gap kind is collected with a stable ID, its source facts and the
//     columns it involves, and renders as a placeholder in its fixed wrapper;
//   - rendering with fills equals the skeleton with each placeholder
//     replaced by its fill, so fills change nothing outside their sites;
//   - sites that strict mode refuses for other reasons still fail.

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/driver"
	exprir "github.com/johndauphine/smt/internal/expr"
	"github.com/johndauphine/smt/schema/canonical"
)

// gapRenderer returns a strict renderer and a gap renderer for one
// direction, with fresh sites holding fills.
func gapRenderer(t *testing.T, source, target string, fills map[string]string) (Renderer, Renderer, *gaps.Sites) {
	t.Helper()
	_, strict := strictPair(t, source, target)
	sites, err := gaps.NewSites(fills)
	if err != nil {
		t.Fatalf("NewSites: %v", err)
	}
	return strict, strict.WithGaps(sites), sites
}

// gapTable has one site of every column-level gap kind: a default outside
// the expression IR, a stored and a virtual computed column, and a plain
// column of an unknown type.
func gapTable() driver.Table {
	table := strictTable()
	table.Columns[2].DefaultExpression = "user_name()"
	table.Columns = append(table.Columns,
		driver.Column{Name: "doubled", DataType: "bigint", Precision: 19, IsComputed: true, ComputedPersisted: true, ComputedExpression: "[quantity] * 2"},
		driver.Column{Name: "label", DataType: "varchar", MaxLength: 50, IsNullable: true, IsComputed: true, ComputedExpression: "upper(description)"},
		driver.Column{Name: "shape", DataType: "frobnicator", IsNullable: true},
	)
	return table
}

var (
	gapCheck  = driver.CheckConstraint{Name: "ck_orders_owner", Definition: "description LIKE current_user"}
	gapFilter = driver.Index{Name: "ix_orders_open", Columns: []string{"quantity"}, Filter: "([quantity]>(0))"}
)

// renderGapObjects renders the gap table, its check and (except on MySQL,
// which has no filtered indexes) its filtered index.
func renderGapObjects(t *testing.T, r Renderer, target string) []string {
	t.Helper()
	table := gapTable()
	sqlTable, _, err := r.CreateTableDDL(&table)
	if err != nil {
		t.Fatalf("%s: table: %v", target, err)
	}
	check := gapCheck
	sqlCheck, err := r.CreateCheckConstraintDDL(&table, &check)
	if err != nil {
		t.Fatalf("%s: check: %v", target, err)
	}
	out := []string{sqlTable, sqlCheck}
	if target != "mysql" {
		index := gapFilter
		sqlIndex, err := r.CreateIndexDDL(&table, &index)
		if err != nil {
			t.Fatalf("%s: filtered index: %v", target, err)
		}
		out = append(out, sqlIndex)
	}
	return out
}

func TestGapModeWithoutGapsMatchesStrictOutput(t *testing.T) {
	for _, source := range strictEngines {
		for _, target := range strictEngines {
			strict, gapped, sites := gapRenderer(t, source, target, nil)
			table := strictTable()
			want, _, errA := strict.CreateTableDDL(&table)
			got, _, errB := gapped.CreateTableDDL(&table)
			if errA != nil || errB != nil || got != want {
				t.Fatalf("%s to %s: table differs or fails: %v, %v\n%s\n%s", source, target, errA, errB, want, got)
			}
			index := driver.Index{Name: "ix_orders_quantity", Columns: []string{"quantity"}}
			wantIndex, errA := strict.CreateIndexDDL(&table, &index)
			gotIndex, errB := gapped.CreateIndexDDL(&table, &index)
			if errA != nil || errB != nil || gotIndex != wantIndex {
				t.Fatalf("%s to %s: index differs or fails: %v, %v", source, target, errA, errB)
			}
			for _, predicate := range []string{"quantity > 0", "quantity IN (1, 2, 3)", "description <> 'x''; --'", "description LIKE 'a%'"} {
				check := driver.CheckConstraint{Name: "ck_orders", Definition: predicate}
				want, errA := strict.CreateCheckConstraintDDL(&table, &check)
				got, errB := gapped.CreateCheckConstraintDDL(&table, &check)
				if errA != nil || errB != nil || got != want {
					t.Errorf("%s to %s: check %q differs or fails: %v, %v", source, target, predicate, errA, errB)
				}
			}
			if recorded := sites.Gaps(); len(recorded) != 0 {
				t.Errorf("%s to %s: recorded gaps for translatable input: %+v", source, target, recorded)
			}
		}
	}
}

// expectedGaps lists the gaps the gap objects produce on target, in the
// order Sites.Gaps returns them.
func expectedGaps(target string) []gaps.Gap {
	want := []gaps.Gap{
		{Kind: gaps.Default, Column: "description", SourceExpr: "user_name()"},
		{Kind: gaps.Check, Object: "ck_orders_owner", SourceExpr: gapCheck.Definition},
		{Kind: gaps.Computed, Column: "doubled", SourceExpr: "[quantity] * 2"},
		{Kind: gaps.Computed, Column: "label", SourceExpr: "upper(description)"},
	}
	if target != "mysql" {
		want = append(want, gaps.Gap{Kind: gaps.IndexFilter, Object: gapFilter.Name, SourceExpr: gapFilter.Filter})
	}
	return append(want, gaps.Gap{Kind: gaps.Type, Column: "shape", SourceExpr: "frobnicator"})
}

func TestGapModeCollectsEveryKindOnEveryTarget(t *testing.T) {
	for _, source := range strictEngines {
		for _, target := range strictEngines {
			collectEveryKind(t, source, target)
		}
	}
}

func collectEveryKind(t *testing.T, source, target string) {
	t.Helper()
	{
		_, gapped, sites := gapRenderer(t, source, target, nil)
		skeleton := strings.Join(renderGapObjects(t, gapped, target), ";\n")

		got := sites.Gaps()
		want := expectedGaps(target)
		if len(got) != len(want) {
			t.Fatalf("%s: got %d gaps, want %d: %+v", target, len(got), len(want), got)
		}
		for i, g := range got {
			w := want[i]
			if g.Kind != w.Kind || g.Site() != w.Site() || g.SourceExpr != w.SourceExpr {
				t.Errorf("%s: gap %d is %s %s %q, want %s %s %q", target, i, g.Kind, g.Site(), g.SourceExpr, w.Kind, w.Site(), w.SourceExpr)
			}
			if g.Table != "orders" || g.Source != source || g.Target != target || g.Reason == "" {
				t.Errorf("%s: gap %s lacks its facts: %+v", target, g.ID, g)
			}
			if g.ID != gaps.SiteID(g.Kind, "orders", g.Site()) {
				t.Errorf("%s: gap ID %s is not the stable site ID", target, g.ID)
			}
			if strings.Count(skeleton, sites.Placeholder(g.ID)) != 1 {
				t.Errorf("%s: placeholder for %s %s does not occur exactly once:\n%s", target, g.Kind, g.Site(), skeleton)
			}
		}
		if unfilled := sites.Unfilled(); len(unfilled) != len(got) {
			t.Errorf("%s: %d of %d gaps unfilled, want all", target, len(unfilled), len(got))
		}

		// Involved columns: the computed column's own column first, then
		// what its expression mentions; the filter mentions quantity.
		byKindSite := map[string]gaps.Gap{}
		for _, g := range got {
			byKindSite[string(g.Kind)+"/"+g.Site()] = g
		}
		doubled := byKindSite["computed/doubled"]
		if len(doubled.Columns) != 2 || doubled.Columns[0].Name != "doubled" || doubled.Columns[1] != (gaps.ColumnRef{Name: "quantity", SourceType: "smallint"}) {
			t.Errorf("%s: computed gap columns = %+v", target, doubled.Columns)
		}
		if shape := byKindSite["type/shape"]; len(shape.Columns) != 1 || shape.Columns[0].SourceType != "frobnicator" {
			t.Errorf("%s: type gap columns = %+v", target, shape.Columns)
		}
		if check := byKindSite["check/ck_orders_owner"]; len(check.Columns) != 1 || check.Columns[0].Name != "description" {
			t.Errorf("%s: check gap columns = %+v", target, check.Columns)
		}

		// Each placeholder sits inside its fixed wrapper.
		ph := func(kind gaps.Kind, site string) string { return sites.Placeholder(gaps.SiteID(kind, "orders", site)) }
		wrappers := []string{
			"DEFAULT (" + ph(gaps.Default, "description") + ")",
			"CHECK (" + ph(gaps.Check, "ck_orders_owner") + ")",
		}
		switch target {
		case "postgres":
			wrappers = append(wrappers,
				`"doubled" bigint GENERATED ALWAYS AS (`+ph(gaps.Computed, "doubled")+") STORED NOT NULL",
				// PostgreSQL has only stored generated columns.
				`"label" character varying(50) GENERATED ALWAYS AS (`+ph(gaps.Computed, "label")+") STORED,",
				`"shape" `+ph(gaps.Type, "shape")+",",
				" WHERE ("+ph(gaps.IndexFilter, gapFilter.Name)+")")
		case "mssql":
			wrappers = append(wrappers,
				"[doubled] AS ("+ph(gaps.Computed, "doubled")+") PERSISTED NOT NULL",
				"[label] AS ("+ph(gaps.Computed, "label")+"),",
				"[shape] "+ph(gaps.Type, "shape")+",",
				" WHERE ("+ph(gaps.IndexFilter, gapFilter.Name)+")")
		case "mysql":
			wrappers = append(wrappers,
				"`doubled` BIGINT GENERATED ALWAYS AS ("+ph(gaps.Computed, "doubled")+") STORED NOT NULL",
				"GENERATED ALWAYS AS ("+ph(gaps.Computed, "label")+") VIRTUAL,",
				"`shape` "+ph(gaps.Type, "shape")+",")
		}
		for _, w := range wrappers {
			if !strings.Contains(skeleton, w) {
				t.Errorf("%s: skeleton lacks %q:\n%s", target, w, skeleton)
			}
		}
	}
}

func TestGapModeFillsReplaceOnlyTheirSites(t *testing.T) {
	fragments := map[gaps.Kind]string{
		gaps.Default: "'system'", gaps.Check: "description IS NOT NULL", gaps.Computed: "quantity * 2",
		gaps.IndexFilter: "quantity > 0", gaps.Type: "TEXT",
	}
	for _, source := range strictEngines {
		for _, target := range strictEngines {
			_, skeletonRenderer, skeletonSites := gapRenderer(t, source, target, nil)
			skeleton := strings.Join(renderGapObjects(t, skeletonRenderer, target), ";\n")

			fills := map[string]string{}
			for _, g := range skeletonSites.Gaps() {
				fills[g.ID] = fragments[g.Kind] + " /* " + string(g.Kind) + " " + g.Site() + " */"
			}
			want, err := skeletonSites.Compose(skeleton, fills)
			if err != nil {
				t.Fatalf("%s to %s: compose: %v", source, target, err)
			}

			_, filledRenderer, filledSites := gapRenderer(t, source, target, fills)
			got := strings.Join(renderGapObjects(t, filledRenderer, target), ";\n")
			if got != want {
				t.Errorf("%s to %s: filled render is not the composed skeleton\nwant:\n%s\ngot:\n%s", source, target, want, got)
			}
			if strings.Contains(got, "<<smt-gap:") {
				t.Errorf("%s to %s: filled render holds a placeholder:\n%s", source, target, got)
			}
			if unfilled, unused := filledSites.Unfilled(), filledSites.Unused(); len(unfilled) != 0 || len(unused) != 0 {
				t.Errorf("%s to %s: unfilled %+v, unused %v", source, target, unfilled, unused)
			}
		}
	}
}

// A fill whose site the renderer translates itself is never consumed, so
// Unused reports it instead of the fill being dropped silently.
func TestGapModeReportsFillsForTranslatedSites(t *testing.T) {
	stray := gaps.SiteID(gaps.Default, "orders", "quantity")
	_, gapped, sites := gapRenderer(t, "mssql", "mysql", map[string]string{stray: "42"})
	table := strictTable()
	if _, _, err := gapped.CreateTableDDL(&table); err != nil {
		t.Fatal(err)
	}
	if unused := sites.Unused(); len(unused) != 1 || unused[0] != stray {
		t.Errorf("Unused() = %v, want [%s]", unused, stray)
	}
}

func TestGapModeStillRefusesOtherSites(t *testing.T) {
	for _, target := range strictEngines {
		_, gapped, sites := gapRenderer(t, "mssql", target, nil)

		override := strictTable()
		override.Columns[1].DefaultExpressionOverride = "1); DROP TABLE victim; --"
		_, _, err := gapped.CreateTableDDL(&override)
		requireStrictRefusal(t, target+": default override", err)

		table := strictTable()
		checkOverride := driver.CheckConstraint{Name: "ck_override", Definition: "description LIKE current_user", DefinitionOverride: "1 = 1"}
		_, err = gapped.CreateCheckConstraintDDL(&table, &checkOverride)
		requireStrictRefusal(t, target+": check override", err)

		expression := driver.Index{Name: "ix_expression", Columns: []string{"lower(description)"}, ColumnExpressions: []bool{true}, Filter: "quantity > 0"}
		_, err = gapped.CreateIndexDDL(&table, &expression)
		requireStrictRefusal(t, target+": expression index", err)
		if !errors.Is(err, exprir.ErrUnsupported) {
			t.Errorf("%s: expression index error is not classifiable: %v", target, err)
		}

		// A type gap needs a plain column.
		for _, col := range []driver.Column{
			{Name: "shape", DataType: "frobnicator", DefaultExpression: "user_name()"},
			{Name: "shape", DataType: "frobnicator", IsIdentity: true},
			{Name: "shape", DataType: "frobnicator", IsComputed: true, ComputedExpression: "1"},
		} {
			typed := strictTable()
			typed.Columns = append(typed.Columns, col)
			_, _, err := gapped.CreateTableDDL(&typed)
			if err == nil || !errors.Is(err, canonical.ErrUnknownType) {
				t.Errorf("%s: unknown type on %+v: error %v, want the unknown-type error", target, col, err)
			}
		}

		// A lone column definition has no table, so it cannot name a gap
		// until the caller supplies one.
		col := driver.Column{Name: "description", DataType: "varchar", MaxLength: 40, IsNullable: true, DefaultExpression: "user_name()"}
		if _, _, err := gapped.ColumnDefinition(col, strictTable().Columns); err == nil {
			t.Errorf("%s: column gap without a table context accepted", target)
		}
		def, _, err := gapped.WithGapTable("orders").ColumnDefinition(col, strictTable().Columns)
		if err != nil || !strings.Contains(def, "DEFAULT ("+sites.Placeholder(gaps.SiteID(gaps.Default, "orders", "description"))+")") {
			t.Errorf("%s: column gap with a table context: %q, %v", target, def, err)
		}
	}

	// MySQL has no filtered indexes, so strict mode's refusal stands.
	_, gapped, sites := gapRenderer(t, "mssql", "mysql", nil)
	table := strictTable()
	filtered := gapFilter
	_, err := gapped.CreateIndexDDL(&table, &filtered)
	requireStrictRefusal(t, "mysql filtered index", err)

	// ON UPDATE is never a gap, even after the column's default became one.
	onUpdate := strictTable()
	onUpdate.Columns[2].DefaultExpression = "user_name()"
	onUpdate.Columns[2].OnUpdateExpression = "user_name()"
	_, _, err = gapped.CreateTableDDL(&onUpdate)
	requireStrictRefusal(t, "mysql ON UPDATE", err)
	if err != nil && (!strings.Contains(err.Error(), "ON UPDATE of description") || strings.Contains(err.Error(), "default of")) {
		t.Errorf("mysql ON UPDATE error does not name the clause: %v", err)
	}

	// A computed column with no expression is an error, not a gap.
	empty := strictTable()
	empty.Columns = append(empty.Columns, driver.Column{Name: "blank", DataType: "int", IsComputed: true})
	for _, target := range strictEngines {
		_, r, _ := gapRenderer(t, "mssql", target, nil)
		if _, _, err := r.CreateTableDDL(&empty); err == nil || !strings.Contains(err.Error(), "has no expression") {
			t.Errorf("%s: empty computed expression: %v", target, err)
		}
	}
	if recorded := sites.Gaps(); len(recorded) != 0 {
		t.Errorf("failed renders recorded gaps: %+v", recorded)
	}
}

// A render that fails after resolving some gaps records none of them, so
// the gap list matches the skeletons that were actually produced.
func TestGapModeFailedRenderRecordsNoGaps(t *testing.T) {
	for _, target := range strictEngines {
		_, gapped, sites := gapRenderer(t, "mssql", target, nil)
		table := gapTable()
		table.Columns = append(table.Columns, driver.Column{Name: "z", DataType: "int", DefaultExpression: "1", DefaultExpressionOverride: "2"})
		if _, _, err := gapped.CreateTableDDL(&table); err == nil {
			t.Fatalf("%s: override accepted", target)
		}
		if _, _, err := gapped.ColumnDefinition(table.Columns[len(table.Columns)-1], table.Columns); err == nil {
			t.Fatalf("%s: lone override accepted", target)
		}
		if recorded := sites.Gaps(); len(recorded) != 0 {
			t.Errorf("%s: failed render recorded %d gaps", target, len(recorded))
		}
	}
}

// The lossy unknown-type policies map unknown types themselves, so they
// produce no type gaps.
func TestGapModeLossyPoliciesProduceNoTypeGaps(t *testing.T) {
	for _, policy := range []string{"warn", "text_fallback"} {
		for _, target := range strictEngines {
			r, err := NewRenderer(target, "", policy)
			if err != nil {
				t.Fatal(err)
			}
			sites, _ := gaps.NewSites(nil)
			table := strictTable()
			table.Columns = append(table.Columns, driver.Column{Name: "shape", DataType: "frobnicator", IsNullable: true})
			if _, _, err := r.WithSource("mssql").WithGaps(sites).CreateTableDDL(&table); err != nil {
				t.Fatalf("%s %s: %v", policy, target, err)
			}
			if recorded := sites.Gaps(); len(recorded) != 0 {
				t.Errorf("%s %s: recorded %+v", policy, target, recorded)
			}
		}
	}
}

// SMT renders objects concurrently into one Sites; the result must match a
// sequential render.
func TestGapModeConcurrentRendersShareSites(t *testing.T) {
	for _, target := range strictEngines {
		_, gapped, sites := gapRenderer(t, "mssql", target, nil)
		var wg sync.WaitGroup
		errs := make(chan error, 16)
		for i := range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				table := gapTable()
				table.Name = fmt.Sprintf("orders_%d", i%4)
				if _, _, err := gapped.CreateTableDDL(&table); err != nil {
					errs <- err
				}
				check := gapCheck
				if _, err := gapped.CreateCheckConstraintDDL(&table, &check); err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("%s: %v", target, err)
		}
		// Four distinct tables, each with four column gaps (a default, two
		// computed columns, a type) and one check gap.
		if n := len(sites.Gaps()); n != 4*5 {
			t.Errorf("%s: recorded %d gaps, want %d", target, n, 4*5)
		}
	}
}

// The unknown-type error keeps its historical text and now also unwraps to
// canonical.ErrUnknownType.
func TestUnknownTypeErrorKeepsItsText(t *testing.T) {
	for _, target := range strictEngines {
		plain, _ := strictPair(t, "mssql", target)
		table := strictTable()
		table.Columns = append(table.Columns, driver.Column{Name: "shape", DataType: "frobnicator"})
		_, _, err := plain.CreateTableDDL(&table)
		if err == nil || !strings.HasSuffix(err.Error(), `unsupported source type "frobnicator"`) || !errors.Is(err, canonical.ErrUnknownType) {
			t.Errorf("%s: unknown type error = %v", target, err)
		}
	}
}
