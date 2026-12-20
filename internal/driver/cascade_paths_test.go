package driver

import (
	"strings"
	"testing"
)

// fkTable builds a table whose foreign keys reference the given parents with
// the given ON DELETE / ON UPDATE actions.
func fkTable(name string, fks ...ForeignKey) Table {
	return Table{Name: name, ForeignKeys: fks}
}

func fk(name, ref, onDelete, onUpdate string) ForeignKey {
	return ForeignKey{Name: name, RefTable: ref, OnDelete: onDelete, OnUpdate: onUpdate}
}

// TestCheckSQLServerCascadePaths pins which foreign-key graphs SQL Server
// refuses (cycles or multiple cascade paths) and which it accepts.
func TestCheckSQLServerCascadePaths(t *testing.T) {
	cases := []struct {
		name    string
		target  string
		tables  []Table
		wantErr string // empty: no error expected
	}{
		{
			// Sakila: film references language twice, both ON UPDATE CASCADE.
			name:   "two cascading keys to one parent",
			target: "mssql",
			tables: []Table{
				fkTable("language"),
				fkTable("film",
					fk("fk_film_language", "language", "NO ACTION", "CASCADE"),
					fk("fk_film_language_original", "language", "NO ACTION", "CASCADE")),
			},
			wantErr: `"fk_film_language" and "fk_film_language_original"`,
		},
		{
			name:   "diamond of delete cascades",
			target: "sqlserver",
			tables: []Table{
				fkTable("a"),
				fkTable("b", fk("b_a", "a", "CASCADE", "NO ACTION")),
				fkTable("c", fk("c_a", "A", "SET NULL", "NO ACTION")),
				fkTable("d", fk("d_b", "b", "CASCADE", "NO ACTION"), fk("d_c", "c", "CASCADE", "NO ACTION")),
			},
			wantErr: "two ON DELETE cascade paths",
		},
		{
			name:    "cascading self-reference",
			target:  "mssql",
			tables:  []Table{fkTable("emp", fk("emp_mgr", "emp", "CASCADE", "NO ACTION"))},
			wantErr: "closes a cycle of ON DELETE",
		},
		{
			name:   "single chain is allowed",
			target: "mssql",
			tables: []Table{
				fkTable("a"),
				fkTable("b", fk("b_a", "a", "CASCADE", "CASCADE")),
				fkTable("c", fk("c_b", "b", "CASCADE", "CASCADE")),
			},
		},
		{
			name:   "duplicate NO ACTION keys are allowed",
			target: "mssql",
			tables: []Table{
				fkTable("language"),
				fkTable("film",
					fk("f1", "language", "NO ACTION", "NO ACTION"),
					fk("f2", "language", "RESTRICT", "NO ACTION")),
			},
		},
		{
			// One path cascades deletes, the other only updates: no collision.
			name:   "delete and update paths are separate",
			target: "mssql",
			tables: []Table{
				fkTable("p"),
				fkTable("c", fk("c1", "p", "CASCADE", "NO ACTION"), fk("c2", "p", "NO ACTION", "CASCADE")),
			},
		},
		{
			// The parent is not migrated, so neither key can form a path.
			name:   "parent outside the migrated tables is skipped",
			target: "mssql",
			tables: []Table{
				fkTable("film", fk("f1", "language", "CASCADE", "CASCADE"), fk("f2", "language", "CASCADE", "CASCADE")),
			},
		},
		{
			name:   "other targets are not checked",
			target: "postgres",
			tables: []Table{
				fkTable("language"),
				fkTable("film", fk("f1", "language", "CASCADE", "CASCADE"), fk("f2", "language", "CASCADE", "CASCADE")),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckSQLServerCascadePaths(tc.target, tc.tables)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}
