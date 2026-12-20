package ddl

import (
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/driver"
)

// TestReferentialActionRestrictOnSQLServer pins that SQL Server, which has no
// RESTRICT keyword, receives NO ACTION, while targets that accept RESTRICT
// keep it. Sakila's MySQL foreign keys use ON DELETE RESTRICT.
func TestReferentialActionRestrictOnSQLServer(t *testing.T) {
	fk := &driver.ForeignKey{Name: "fk_address_city", Columns: []string{"city_id"},
		RefTable: "city", RefColumns: []string{"city_id"}, OnDelete: "RESTRICT", OnUpdate: "CASCADE"}
	cases := map[string]string{
		"mssql":    " ON DELETE NO ACTION ON UPDATE CASCADE",
		"mysql":    " ON DELETE RESTRICT ON UPDATE CASCADE",
		"postgres": " ON DELETE RESTRICT ON UPDATE CASCADE",
	}
	for target, want := range cases {
		r, err := NewRenderer(target, "public", "fail")
		if err != nil {
			t.Fatalf("%s: NewRenderer: %v", target, err)
		}
		got, err := r.WithSource("mysql").CreateForeignKeyDDL(&driver.Table{Name: "address"}, fk)
		if err != nil {
			t.Fatalf("%s: CreateForeignKeyDDL: %v", target, err)
		}
		if !strings.HasSuffix(got, want) {
			t.Errorf("%s: got %q, want suffix %q", target, got, want)
		}
	}
}

// TestSQLServerKeyStorageSameEngineOnly pins that a NONCLUSTERED primary key
// and a CLUSTERED index are kept SQL Server to SQL Server and dropped for any
// other source, where no such storage choice exists.
func TestSQLServerKeyStorageSameEngineOnly(t *testing.T) {
	table := driver.Table{Name: "Region", PrimaryKey: []string{"RegionID"}, PrimaryKeyNonClustered: true,
		Columns: []driver.Column{{Name: "RegionID", DataType: "int"}, {Name: "RegionDescription", DataType: "nchar", MaxLength: 50}}}
	idx := &driver.Index{Name: "ix_region_desc", Columns: []string{"RegionDescription"}, IsClustered: true}
	base, err := NewRenderer("mssql", "dbo", "fail")
	if err != nil {
		t.Fatalf("NewRenderer: %v", err)
	}
	for source, keep := range map[string]bool{"mssql": true, "mysql": false, "postgres": false} {
		r := base.WithSource(source)
		create, _, err := r.CreateTableDDL(&table)
		if err != nil {
			t.Fatalf("%s: CreateTableDDL: %v", source, err)
		}
		index, err := r.CreateIndexDDL(&table, idx)
		if err != nil {
			t.Fatalf("%s: CreateIndexDDL: %v", source, err)
		}
		if got := strings.Contains(create, "PRIMARY KEY NONCLUSTERED ("); got != keep {
			t.Errorf("%s: NONCLUSTERED kept = %t, want %t in %q", source, got, keep, create)
		}
		if got := strings.HasPrefix(index, "CREATE CLUSTERED INDEX "); got != keep {
			t.Errorf("%s: CLUSTERED kept = %t, want %t in %q", source, got, keep, index)
		}
	}
}
