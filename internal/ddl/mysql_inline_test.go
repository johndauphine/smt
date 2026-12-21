// Guard the MySQL hybrid table wrappers. Ordinary renderer modes must not
// acquire a way to place extra clauses in CREATE TABLE.
package ddl

import (
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/driver"
)

func TestMySQLInlineConstraintWrappers(t *testing.T) {
	plain, strict := strictPair(t, "mysql", "mysql")
	sites, err := gaps.NewSites(nil)
	if err != nil {
		t.Fatal(err)
	}
	hybrid := strict.WithGaps(sites)
	table := strictTable()
	create, _, err := hybrid.CreateTableDDL(&table)
	if err != nil {
		t.Fatal(err)
	}
	check, err := hybrid.CreateCheckConstraintDDL(&table, &driver.CheckConstraint{Name: "qty", Definition: "quantity > 0"})
	if err != nil {
		t.Fatal(err)
	}
	if sql, err := hybrid.InlineMySQLConstraints(table.Name, create, nil); err != nil || sql != create {
		t.Fatalf("table without constraints changed: %v", err)
	}
	for _, tc := range []struct {
		name        string
		renderer    Renderer
		create, add string
	}{
		{"ordinary", plain, create, check},
		{"deterministic verification", strict, create, check},
		{"wrong table", hybrid, strings.Replace(create, "orders", "other", 1), check},
		{"wrong constraint owner", hybrid, create, strings.Replace(check, "orders", "other", 1)},
		{"unexpected suffix", hybrid, create + " extra", check},
		{"wrong statement", hybrid, create, strings.Replace(check, "ADD CONSTRAINT", "DROP CONSTRAINT", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if sql, err := tc.renderer.InlineMySQLConstraints(table.Name, tc.create, []string{tc.add}); err == nil || sql != "" {
				t.Fatal("unexpected table layout was accepted")
			}
		})
	}
}
