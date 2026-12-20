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

// TestSignedTinyIntOnSQLServer pins that a signed MySQL TINYINT, which SQL
// Server's 0..255 TINYINT cannot hold, renders as SMALLINT, while an
// unsigned one and a SQL Server source keep TINYINT.
func TestSignedTinyIntOnSQLServer(t *testing.T) {
	base, err := NewRenderer("mssql", "dbo", "fail")
	if err != nil {
		t.Fatalf("NewRenderer: %v", err)
	}
	cases := []struct {
		source   string
		unsigned bool
		want     string
	}{
		{"mysql", false, "SMALLINT"},
		{"mysql", true, "TINYINT"},
		{"mssql", false, "TINYINT"},
	}
	for _, tc := range cases {
		table := driver.Table{Name: "t", Columns: []driver.Column{{Name: "b", DataType: "tinyint", IsUnsigned: tc.unsigned}}}
		_, types, err := base.WithSource(tc.source).CreateTableDDL(&table)
		if err != nil {
			t.Fatalf("%+v: CreateTableDDL: %v", tc, err)
		}
		if types["b"] != tc.want {
			t.Errorf("%+v: got %q, want %q", tc, types["b"], tc.want)
		}
	}
}

// TestSQLServerTinyIntDomain checks the rendered declaration, not only
// the canonical type, which deliberately does not infer a source's sign.
func TestSQLServerTinyIntDomain(t *testing.T) {
	for _, tc := range []struct{ target, want string }{
		{"mysql", "TINYINT UNSIGNED"}, {"postgres", "SMALLINT"}, {"mssql", "TINYINT"},
	} {
		r, err := NewRenderer(tc.target, "app", "fail")
		if err != nil {
			t.Fatal(err)
		}
		table := driver.Table{Name: "t", Columns: []driver.Column{{Name: "n", DataType: "tinyint", Precision: 3}}}
		ddl, types, err := r.WithSource("mssql").CreateTableDDL(&table)
		if err != nil || strings.ToUpper(types["n"]) != tc.want || !strings.Contains(strings.ToUpper(ddl), tc.want) {
			t.Errorf("%s: got %s, %s (%v), want %s", tc.target, ddl, types["n"], err, tc.want)
		}
	}
}
