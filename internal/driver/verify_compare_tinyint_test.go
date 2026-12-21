package driver

import "testing"

// TestCompareColumnsSignedTinyIntOnSQLServer pins that the comparator
// expects the SMALLINT the renderer writes for a signed MySQL TINYINT on SQL
// Server, so drift and review report no false delta, and still flags a
// TINYINT target that would lose negative values.
func TestCompareColumnsSignedTinyIntOnSQLServer(t *testing.T) {
	src := []Column{{Name: "a", DataType: "tinyint", Precision: 3}}
	if deltas := CompareColumns(src, []Column{{Name: "a", DataType: "smallint", Precision: 5}}, "mysql", "mssql"); len(deltas) != 0 {
		t.Errorf("SMALLINT target reported: %v", deltas)
	}
	if deltas := CompareColumns(src, []Column{{Name: "a", DataType: "tinyint", Precision: 3}}, "mysql", "mssql"); len(deltas) == 0 {
		t.Error("TINYINT target accepted for a signed MySQL source")
	}
}

func TestCompareSQLServerTinyIntDomain(t *testing.T) {
	source := []Column{{Name: "n", DataType: "tinyint", Precision: 3}}
	mysql := []Column{{Name: "n", DataType: "tinyint", Precision: 3, IsUnsigned: true}}
	if d := CompareColumns(source, mysql, "mssql", "mysql"); len(d) != 0 {
		t.Errorf("false drift for unsigned target: %v", d)
	}
	mysql[0].IsUnsigned = false
	if d := CompareColumns(source, mysql, "mssql", "mysql"); len(d) == 0 {
		t.Error("signed MySQL TINYINT loses values above 127")
	}
}
