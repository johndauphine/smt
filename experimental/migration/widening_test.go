package migration

import (
	"fmt"
	"testing"
)

// TestAcceptUnsignedWidening pins the cross-engine rule: an unsigned source
// integer matches a target column that holds its whole range, and still
// differs from one that does not.
func TestAcceptUnsignedWidening(t *testing.T) {
	cases := []struct {
		name     string
		want     comparisonColumn
		got      comparisonColumn
		accepted bool
	}{
		{"int unsigned to bigint", comparisonColumn{Bits: 32, Unsigned: true}, comparisonColumn{Bits: 64}, true},
		{"int unsigned to int", comparisonColumn{Bits: 32, Unsigned: true}, comparisonColumn{Bits: 32}, false},
		{"smallint unsigned to int", comparisonColumn{Bits: 16, Unsigned: true}, comparisonColumn{Bits: 32}, true},
		{"mediumint unsigned to int", comparisonColumn{Bits: 24, Unsigned: true}, comparisonColumn{Bits: 32}, true},
		{"tinyint unsigned to SQL Server tinyint", comparisonColumn{Bits: 8, Unsigned: true}, comparisonColumn{Bits: 8, Unsigned: true}, true},
		{"SQL Server tinyint to smallint", comparisonColumn{Bits: 8, Unsigned: true}, comparisonColumn{Bits: 16}, true},
		{"bigint unsigned to numeric(20,0)", comparisonColumn{Bits: 64, Unsigned: true}, comparisonColumn{Precision: 20}, true},
		{"bigint unsigned to numeric(19,0)", comparisonColumn{Bits: 64, Unsigned: true}, comparisonColumn{Precision: 19}, false},
		{"bigint unsigned to numeric(22,2)", comparisonColumn{Bits: 64, Unsigned: true}, comparisonColumn{Precision: 22, Scale: 2}, false},
		{"bigint unsigned identity to bigint", comparisonColumn{Bits: 64, Unsigned: true}, comparisonColumn{Bits: 64}, false},
		{"signed tinyint to smallint", comparisonColumn{Bits: 8}, comparisonColumn{Bits: 16}, true},
		{"signed tinyint to SQL Server tinyint", comparisonColumn{Bits: 8}, comparisonColumn{Bits: 8, Unsigned: true}, false},
		{"signed int to int unsigned", comparisonColumn{Bits: 32}, comparisonColumn{Bits: 32, Unsigned: true}, false},
		{"signed bigint to numeric(19,0)", comparisonColumn{Bits: 64}, comparisonColumn{Precision: 19}, true},
		{"signed int to unsigned decimal(20,0)", comparisonColumn{Bits: 32}, comparisonColumn{Precision: 20, Unsigned: true}, false},
		{"unsigned int to unsigned decimal(20,0)", comparisonColumn{Bits: 32, Unsigned: true}, comparisonColumn{Precision: 20, Unsigned: true}, true},
		{"bigint to int", comparisonColumn{Bits: 64}, comparisonColumn{Bits: 32}, false},
		{"tinytext to unbounded text", comparisonColumn{TypedDeclaration: textDecl(255)}, comparisonColumn{TypedDeclaration: textDecl(-1)}, true},
		{"varchar(50) to varchar(80)", comparisonColumn{TypedDeclaration: textDecl(50)}, comparisonColumn{TypedDeclaration: textDecl(80)}, true},
		{"varchar(80) to varchar(50)", comparisonColumn{TypedDeclaration: textDecl(80)}, comparisonColumn{TypedDeclaration: textDecl(50)}, false},
		{"unbounded text to varchar(80)", comparisonColumn{TypedDeclaration: textDecl(-1)}, comparisonColumn{TypedDeclaration: textDecl(80)}, false},
	}
	for _, tc := range cases {
		tc.want.Name, tc.got.Name = "id", "id"
		want := []comparisonTable{{Name: "t", Columns: []comparisonColumn{tc.want}}}
		got := []comparisonTable{{Name: "t", Columns: []comparisonColumn{tc.got}}}
		acceptWidening(want, got)
		if matched := jsonDigest(want) == jsonDigest(got); matched != tc.accepted {
			t.Errorf("%s: matched = %t, want %t", tc.name, matched, tc.accepted)
		}
	}
}

// textDecl spells a paired text declaration the way comparisonShape does.
func textDecl(length int) string {
	return fmt.Sprintf("%s(%d,%d)", Text, length, 0)
}

// TestAcceptWideningMatchesByPosition pins that only the widened column is
// rewritten: a second, genuinely narrowed column in the same table still
// differs.
func TestAcceptWideningMatchesByPosition(t *testing.T) {
	want := []comparisonTable{{Name: "t", Columns: []comparisonColumn{{Name: "a", Bits: 32, Unsigned: true}, {Name: "b", Bits: 64}}}}
	got := []comparisonTable{{Name: "t", Columns: []comparisonColumn{{Name: "a", Bits: 64}, {Name: "b", Bits: 32}}}}
	acceptWidening(want, got)
	if want[0].Columns[0] != got[0].Columns[0] {
		t.Errorf("widened column a not accepted: %+v", want[0].Columns[0])
	}
	if want[0].Columns[1] == got[0].Columns[1] {
		t.Error("narrowed column b was accepted")
	}
}

// TestProgramCheckAcceptsSQLServerKeyStorage pins that the deterministic
// program check admits the SQL Server key storage the renderer keeps SQL
// Server to SQL Server, and still refuses it on other engines.
func TestProgramCheckAcceptsSQLServerKeyStorage(t *testing.T) {
	table := programStatement{kind: programTable, table: "Region", object: "Region", primary: "pk_Region",
		sql: "CREATE TABLE [Region] (\n    [RegionID] INT NOT NULL,\n    CONSTRAINT [pk_Region] PRIMARY KEY NONCLUSTERED ([RegionID])\n)"}
	if err := checkProgramStatement("mssql", table); err != nil {
		t.Errorf("NONCLUSTERED primary key refused: %v", err)
	}
	index := programStatement{kind: programIndex, table: "Region", object: "ix_r",
		sql: "CREATE CLUSTERED INDEX [ix_r] ON [Region] ([RegionID])"}
	if err := checkProgramStatement("mssql", index); err != nil {
		t.Errorf("CLUSTERED index refused: %v", err)
	}
	index.sql = "CREATE CLUSTERED INDEX `ix_r` ON `Region` (`RegionID`)"
	if err := checkProgramStatement("mysql", index); err == nil {
		t.Error("CLUSTERED index accepted on MySQL")
	}
}
