package ddl

// Tests for strict expression mode (WithStrictExpressions). Strict mode is
// what the experimental deterministic program uses: every DEFAULT and CHECK
// must render through the expression IR, and forms that would otherwise
// reach the legacy string-rewrite pipeline or be emitted verbatim are
// refused. These tests pin three properties:
//   - strict output is byte-identical to the default output wherever strict
//     mode accepts the input, so the program runs what `smt create` runs;
//   - strict mode refuses every shape that falls outside the IR on a given
//     target, wrapping expr.ErrUnsupported so callers can classify it;
//   - PrimaryKeyName returns the name the table statement emits.

import (
	"errors"
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/driver"
	exprir "github.com/johndauphine/smt/internal/expr"
	"github.com/johndauphine/smt/internal/fidelity"
)

var strictEngines = []string{"mssql", "mysql", "postgres"}

// strictPair builds the default and strict renderers for one direction,
// unqualified and failing on unknown types, as the program builds them.
func strictPair(t *testing.T, source, target string) (Renderer, Renderer) {
	t.Helper()
	r, err := NewRenderer(target, "", "fail")
	if err != nil {
		t.Fatalf("NewRenderer(%s): %v", target, err)
	}
	r = r.WithSource(source)
	return r, r.WithStrictExpressions()
}

// strictTable is a small closed table: numeric and text columns, a numeric
// default, an index and a closed check.
func strictTable() driver.Table {
	return driver.Table{
		Name:       "orders",
		PrimaryKey: []string{"order_id"},
		Columns: []driver.Column{
			{Name: "order_id", DataType: "bigint", Precision: 19},
			{Name: "quantity", DataType: "smallint", Precision: 5, DefaultExpression: "1"},
			{Name: "description", DataType: "varchar", MaxLength: 40, IsNullable: true},
		},
	}
}

func TestStrictModeMatchesDefaultOutputWhenAccepted(t *testing.T) {
	for _, source := range strictEngines {
		for _, target := range strictEngines {
			plain, strict := strictPair(t, source, target)
			table := strictTable()
			wantTable, _, errA := plain.CreateTableDDL(&table)
			gotTable, _, errB := strict.CreateTableDDL(&table)
			if errA != nil || errB != nil || gotTable != wantTable {
				t.Fatalf("%s to %s: table differs or fails: %v, %v\n%s\n%s", source, target, errA, errB, wantTable, gotTable)
			}
			index := driver.Index{Name: "ix_orders_quantity", Columns: []string{"quantity"}}
			wantIndex, errA := plain.CreateIndexDDL(&table, &index)
			gotIndex, errB := strict.CreateIndexDDL(&table, &index)
			if errA != nil || errB != nil || gotIndex != wantIndex {
				t.Fatalf("%s to %s: index differs or fails: %v, %v", source, target, errA, errB)
			}
			for _, predicate := range []string{"quantity > 0", "quantity IN (1, 2, 3)", "description <> 'x''; --'", "description LIKE 'a%'"} {
				check := driver.CheckConstraint{Name: "ck_orders", Definition: predicate}
				want, errA := plain.CreateCheckConstraintDDL(&table, &check)
				got, errB := strict.CreateCheckConstraintDDL(&table, &check)
				if errA != nil || errB != nil || got != want {
					t.Errorf("%s to %s: check %q differs or fails: %v, %v\n%s\n%s", source, target, predicate, errA, errB, want, got)
				}
			}
		}
	}
}

// requireStrictRefusal asserts that strict mode refuses with an error that
// wraps expr.ErrUnsupported.
func requireStrictRefusal(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: strict mode accepted it", what)
	} else if !errors.Is(err, exprir.ErrUnsupported) {
		t.Errorf("%s: error %v does not wrap expr.ErrUnsupported", what, err)
	}
}

func TestStrictModeRefusesShapesOutsideTheIR(t *testing.T) {
	for _, source := range strictEngines {
		for _, target := range strictEngines {
			_, strict := strictPair(t, source, target)
			pair := source + " to " + target

			computed := strictTable()
			computed.Columns = append(computed.Columns, driver.Column{Name: "doubled", DataType: "bigint", IsComputed: true, ComputedExpression: "quantity * 2"})
			_, _, err := strict.CreateTableDDL(&computed)
			requireStrictRefusal(t, pair+": computed column", err)

			override := strictTable()
			override.Columns[1].DefaultExpressionOverride = "1); DROP TABLE victim; --"
			_, _, err = strict.CreateTableDDL(&override)
			requireStrictRefusal(t, pair+": default override", err)

			table := strictTable()
			filtered := driver.Index{Name: "ix_filtered", Columns: []string{"quantity"}, Filter: "quantity > 0"}
			_, err = strict.CreateIndexDDL(&table, &filtered)
			requireStrictRefusal(t, pair+": filtered index", err)
			expression := driver.Index{Name: "ix_expression", Columns: []string{"lower(description)"}, ColumnExpressions: []bool{true}}
			_, err = strict.CreateIndexDDL(&table, &expression)
			requireStrictRefusal(t, pair+": expression index", err)

			checkOverride := driver.CheckConstraint{Name: "ck_override", Definition: "quantity > 0", DefinitionOverride: "quantity > 0) OR (1 = 1"}
			_, err = strict.CreateCheckConstraintDDL(&table, &checkOverride)
			requireStrictRefusal(t, pair+": check override", err)

			predicates := []string{"description LIKE current_user", "quantity LIKE description"}
			if target != "postgres" {
				predicates = append(predicates, "description AT TIME ZONE 'UTC' = 'x'", "CONCAT(description) = 'x'")
			}
			for _, predicate := range predicates {
				check := driver.CheckConstraint{Name: "ck_orders", Definition: predicate}
				_, err := strict.CreateCheckConstraintDDL(&table, &check)
				if err == nil {
					t.Errorf("%s: check %q accepted in strict mode", pair, predicate)
				}
			}
		}
	}
}

// The default renderer passes the closed-but-unrenderable shapes through
// its legacy rewrites on some targets; strict mode must refuse exactly those
// with ErrUnsupported rather than any other error.
func TestStrictModeRefusesLegacyFallbackWithErrUnsupported(t *testing.T) {
	predicates := []string{"description LIKE current_user", "quantity LIKE description", "description AT TIME ZONE 'UTC' = 'x'", "CONCAT(description) = 'x'"}
	fallbacks := 0
	for _, source := range strictEngines {
		for _, target := range strictEngines {
			plain, strict := strictPair(t, source, target)
			table := strictTable()
			for _, predicate := range predicates {
				check := driver.CheckConstraint{Name: "ck_orders", Definition: predicate}
				if _, err := plain.CreateCheckConstraintDDL(&table, &check); err != nil {
					continue
				}
				fallbacks++
				_, err := strict.CreateCheckConstraintDDL(&table, &check)
				if target == "postgres" && !strings.Contains(predicate, "LIKE") {
					continue // AT TIME ZONE and one-argument CONCAT render through the IR on PostgreSQL.
				}
				requireStrictRefusal(t, source+" to "+target+": "+predicate, err)
			}
		}
	}
	if fallbacks == 0 {
		t.Fatal("no shape reached the legacy fallback; the test no longer exercises strict mode")
	}
}

func TestPrimaryKeyNameMatchesEmittedConstraint(t *testing.T) {
	for _, target := range strictEngines {
		_, strict := strictPair(t, "mssql", target)
		for _, name := range []string{"orders", "1orders", strings.Repeat("o", 70)} {
			if target != "postgres" && len(name) > 60 {
				continue // SQL Server and MySQL refuse such names elsewhere.
			}
			table := strictTable()
			table.Name = name
			sql, _, err := strict.CreateTableDDL(&table)
			if err != nil {
				t.Fatalf("%s: %q: %v", target, name, err)
			}
			pk := strict.PrimaryKeyName(&table)
			quoted := map[string]string{"mssql": "[" + pk + "]", "mysql": "`" + pk + "`", "postgres": `"` + pk + `"`}[target]
			if !strings.Contains(sql, "CONSTRAINT "+quoted+" PRIMARY KEY (") {
				t.Errorf("%s: %q: primary key %q not emitted in:\n%s", target, name, pk, sql)
			}
		}
	}
}

// Opt-in fidelity profiles splice override defaults through a separate
// path, so strict mode accepts only the legacy profile.
func TestStrictModeAcceptsOnlyLegacyFidelity(t *testing.T) {
	_, strict := strictPair(t, "mssql", "postgres")
	table := strictTable()
	if _, _, err := strict.CreateTableWithFidelity(&table, fidelity.Legacy); err != nil {
		t.Fatalf("legacy profile refused: %v", err)
	}
	_, _, err := strict.CreateTableWithFidelity(&table, fidelity.Checked)
	requireStrictRefusal(t, "checked fidelity", err)
}
