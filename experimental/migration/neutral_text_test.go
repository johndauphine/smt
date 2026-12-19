package migration

import (
	"testing"
)

// TestNeutralTextShapes pins which character columns become neutral text on
// each engine, the length unit SMT records for them, and which stay out.
func TestNeutralTextShapes(t *testing.T) {
	cases := []struct {
		engine string
		col    ColumnFact
		ok     bool
		length int64
		native string
	}{
		{"postgres", ColumnFact{NativeType: "character varying(20)", Length: pointer(20), Collation: "other:default"}, true, 20, "character varying"},
		{"postgres", ColumnFact{NativeType: "text", Collation: "other:en_US"}, true, -1, "text"},
		{"postgres", ColumnFact{NativeType: "character(5)", Length: pointer(5), Collation: "other:default"}, false, 0, ""},
		{"postgres", ColumnFact{NativeType: "character varying(4001)", Length: pointer(4001), Collation: "other:default"}, false, 0, ""},
		{"postgres", ColumnFact{NativeType: "text", Collation: ""}, false, 0, ""},
		{"mssql", ColumnFact{NativeType: "nvarchar", Length: pointer(40), Collation: "SQL_Latin1_General_CP1_CI_AS"}, true, 20, "nvarchar"},
		{"mssql", ColumnFact{NativeType: "nvarchar", Length: pointer(-1), Collation: "SQL_Latin1_General_CP1_CI_AS"}, true, -1, "nvarchar"},
		{"mssql", ColumnFact{NativeType: "varchar", Length: pointer(15), Collation: "Latin1_General_CI_AS"}, true, 15, "varchar"},
		{"mssql", ColumnFact{NativeType: "nvarchar", Length: pointer(41), Collation: "Latin1_General_CI_AS"}, false, 0, ""},
		{"mssql", ColumnFact{NativeType: "nchar", Length: pointer(10), Collation: "Latin1_General_CI_AS"}, false, 0, ""},
		{"mssql", ColumnFact{NativeType: "ntext", Length: pointer(16), Collation: "Latin1_General_CI_AS"}, false, 0, ""},
		{"mysql", ColumnFact{NativeType: "varchar(50)", Length: pointer(50), Collation: "utf8mb4_0900_ai_ci"}, true, 50, "varchar"},
		{"mysql", ColumnFact{NativeType: "mediumtext", Collation: "utf8mb4_0900_ai_ci"}, true, -1, "mediumtext"},
		{"mysql", ColumnFact{NativeType: "char(2)", Length: pointer(2), Collation: "utf8mb4_0900_ai_ci"}, false, 0, ""},
		{"mysql", ColumnFact{NativeType: "enum('a','b')", Length: pointer(1), Collation: "utf8mb4_0900_ai_ci"}, false, 0, ""},
	}
	for _, c := range cases {
		shape, ok := columnTypedShape(c.engine, c.col)
		if ok != c.ok || ok && (!shape.neutral || shape.kind != Text || shape.length != c.length || shape.native != c.native) {
			t.Errorf("%s %s %s: got %+v %v", c.engine, c.col.NativeType, c.col.Collation, shape, ok)
		}
	}
	// The binary shapes keep precedence and are not neutral.
	if shape, ok := columnTypedShape("mysql", ColumnFact{NativeType: "longtext", Collation: mysqlTextCollation}); !ok || shape.neutral {
		t.Fatal("binary MySQL longtext became neutral")
	}
}

// TestNeutralTextValues pins the neutral alphabet and length bound at the
// protocol's value gate and in concrete evaluation.
func TestNeutralTextValues(t *testing.T) {
	table := Table{Name: "t", Columns: []string{"code"}, ColumnFacts: []ColumnFact{
		{Name: "code", Ordinal: 1, NativeType: "varchar(4)", Length: pointer(4), Collation: "utf8mb4_0900_ai_ci"},
	}}
	shape, _ := columnTypedShape("mysql", table.ColumnFacts[0])
	for text, want := range map[string]bool{
		"": true, "ab12": true, "abcde": false, "Ab": false, "a b": false, "a-b": false, "é": false, "a'": false,
	} {
		v := Value{Kind: Text, Text: text}
		if got := actionValueAllowed("mysql", table, "code", v); got != want {
			t.Errorf("action value %q: got %v", text, got)
		}
		if got := typedValueFits(shape, v); got != want {
			t.Errorf("concrete value %q: got %v", text, got)
		}
	}
	if !actionValueAllowed("mysql", table, "code", Value{Kind: Reference, From: "p", Column: "c"}) {
		t.Fatal("references to neutral columns are refused")
	}
}

// TestNeutralTextScratchAndProgram pins the scratch declaration, which
// keeps the bound, and the renderer input, which keeps the native type.
func TestNeutralTextScratchAndProgram(t *testing.T) {
	cases := []struct {
		engine, scratch, dataType string
		col                       ColumnFact
		maxLength                 int
	}{
		{"postgres", "VARCHAR(20)", "character varying", ColumnFact{NativeType: "character varying(20)", Length: pointer(20), Collation: "other:default"}, 20},
		{"postgres", "TEXT", "text", ColumnFact{NativeType: "text", Collation: "other:default"}, 0},
		{"mssql", "NVARCHAR(20)", "nvarchar", ColumnFact{NativeType: "nvarchar", Length: pointer(40), Collation: "Latin1_General_CI_AS"}, 20},
		{"mssql", "NVARCHAR(MAX)", "varchar", ColumnFact{NativeType: "varchar", Length: pointer(-1), Collation: "Latin1_General_CI_AS"}, -1},
		{"mysql", "VARCHAR(50)", "varchar", ColumnFact{NativeType: "varchar(50)", Length: pointer(50), Collation: "utf8mb4_0900_ai_ci"}, 50},
		{"mysql", "LONGTEXT", "text", ColumnFact{NativeType: "text", Collation: "utf8mb4_0900_ai_ci"}, 65535},
	}
	for _, c := range cases {
		got, err := scratchTypeSQL(c.engine, c.col)
		if err != nil || got != c.scratch {
			t.Errorf("%s %s scratch: %q %v", c.engine, c.col.NativeType, got, err)
		}
		c.col.Name, c.col.Ordinal = "c", 1
		column, err := programColumn(c.engine, c.col, false)
		if err != nil || column.DataType != c.dataType || column.MaxLength != c.maxLength {
			t.Errorf("%s %s program: %+v %v", c.engine, c.col.NativeType, column, err)
		}
	}
}

// TestNeutralTextPairsAndLiterals pins the cross-engine pair rule and the
// literal gap for predicates over neutral columns.
func TestNeutralTextPairsAndLiterals(t *testing.T) {
	c := Catalog{Engine: "mssql", Tables: []Table{{Name: "t", Columns: []string{"code"},
		ColumnFacts: []ColumnFact{{Name: "code", Ordinal: 1, NativeType: "nvarchar", Length: pointer(20), Collation: "Latin1_General_CI_AS"}},
		Objects:     []CatalogObject{{Kind: PrimaryObject, Name: "pk", Columns: []string{"code"}, Enabled: true, Trusted: true}}}}}
	for _, target := range []string{"postgres", "mysql", "mssql"} {
		if !typedPairAllowed(c, target) {
			t.Errorf("neutral text key refused for %s", target)
		}
	}
	for definition, gap := range map[string]bool{
		"code IN ('a1','b2')": false,
		"code <> ''":          false,
		"code IN ('Active')":  true,
		"code = 'it''s'":      true,
		"code = 'open":        true,
		"other = 'Active'":    false, // no neutral column mentioned
	} {
		c.Tables[0].Objects = []CatalogObject{{Kind: CheckObject, Name: "ck", Definition: definition, Enabled: true, Trusted: true}}
		found := false
		for _, g := range assessFacts(c) {
			found = found || g.Reason == "text_literal_outside_neutral_alphabet"
		}
		if found != gap {
			t.Errorf("check %q: literal gap %v", definition, found)
		}
	}
}
