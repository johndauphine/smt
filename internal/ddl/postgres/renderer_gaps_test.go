package postgres

// Direct tests of the PostgreSQL renderer's gap entry points
// (Options.Sites and Options.Table), which internal/ddl's Renderer.WithGaps
// drives. The cross-target behaviour is tested in internal/ddl.

import (
	"errors"
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/driver"
	exprir "github.com/johndauphine/smt/internal/expr"
)

func gapOptions(t *testing.T, table string) (Options, *gaps.Sites) {
	t.Helper()
	sites, err := gaps.NewSites(nil)
	if err != nil {
		t.Fatal(err)
	}
	return Options{UnknownTypePolicy: "fail", SourceDialect: "mssql", Sites: sites, Table: table}, sites
}

func TestColumnWithOptionsReturnsTheTypeGap(t *testing.T) {
	col := driver.Column{Name: "shape", DataType: "frobnicator", IsNullable: true}
	o, sites := gapOptions(t, "orders")
	def, typ, err := RenderColumnWithOptions(col, nil, o)
	placeholder := sites.Placeholder(gaps.SiteID(gaps.Type, "orders", "shape"))
	if err != nil || typ != placeholder || def != `"shape" `+placeholder {
		t.Fatalf("definition %q, type %q, error %v", def, typ, err)
	}

	o, sites = gapOptions(t, "")
	if _, _, err := RenderColumnWithOptions(col, nil, o); err == nil || !strings.Contains(err.Error(), "no table context") {
		t.Errorf("type gap without a table: %v", err)
	}
	if recorded := sites.Gaps(); len(recorded) != 0 {
		t.Errorf("failed render recorded %+v", recorded)
	}
}

func TestOptionsSitesImplyStrictMode(t *testing.T) {
	o, _ := gapOptions(t, "orders")
	col := driver.Column{Name: "qty", DataType: "int", DefaultExpression: "1", DefaultExpressionOverride: "2"}
	if _, err := RenderColumnDefinitionWithOptions(col, nil, o); !errors.Is(err, exprir.ErrUnsupported) {
		t.Errorf("override in gap mode: %v, want a strict refusal", err)
	}
	// Standalone defaults are never gaps.
	if _, err := RenderColumnDefaultWithOptions(driver.Column{Name: "d", DataType: "varchar", MaxLength: 5, DefaultExpression: "user_name()"}, o); !errors.Is(err, exprir.ErrUnsupported) {
		t.Errorf("standalone default outside the IR: %v, want a strict refusal", err)
	}
}

func TestFilledIndexAndCheckThroughOptions(t *testing.T) {
	table := &driver.Table{Name: "orders", Columns: []driver.Column{{Name: "qty", DataType: "int"}}}
	filterID := gaps.SiteID(gaps.IndexFilter, "orders", "ix_open")
	checkID := gaps.SiteID(gaps.Check, "orders", "ck_qty")
	sites, err := gaps.NewSites(map[string]string{filterID: "qty > 0", checkID: "qty IS NOT NULL"})
	if err != nil {
		t.Fatal(err)
	}
	o := Options{UnknownTypePolicy: "fail", SourceDialect: "mssql", Sites: sites}
	idx, err := RenderCreateIndexWithOptions(table, &driver.Index{Name: "ix_open", Columns: []string{"qty"}, Filter: "([qty]>(0))"}, "", o)
	if err != nil || idx != `CREATE INDEX "ix_open" ON "orders" ("qty") WHERE (qty > 0)` {
		t.Errorf("index %q, %v", idx, err)
	}
	chk, err := RenderCreateCheckConstraintWithOptions(table, &driver.CheckConstraint{Name: "ck_qty", Definition: "qty LIKE current_user"}, "", o)
	if err != nil || chk != `ALTER TABLE "orders" ADD CONSTRAINT "ck_qty" CHECK (qty IS NOT NULL)` {
		t.Errorf("check %q, %v", chk, err)
	}
	if unused := sites.Unused(); len(unused) != 0 {
		t.Errorf("unused fills %v", unused)
	}
}
