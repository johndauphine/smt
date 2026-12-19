package migration

import (
	"fmt"
	"strings"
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
		{"mssql", "VARCHAR(20)", "nvarchar", ColumnFact{NativeType: "nvarchar", Length: pointer(40), Collation: "Latin1_General_CI_AS"}, 20},
		{"mssql", "NVARCHAR(MAX)", "varchar", ColumnFact{NativeType: "varchar", Length: pointer(-1), Collation: "Latin1_General_CI_AS"}, -1},
		{"mysql", "VARCHAR(50)", "varchar", ColumnFact{NativeType: "varchar(50)", Length: pointer(50), Collation: "utf8mb4_0900_ai_ci"}, 50},
		{"mysql", "LONGTEXT", "text", ColumnFact{NativeType: "text", Collation: "utf8mb4_0900_ai_ci"}, 65535},
		{"mysql", "VARCHAR(255)", "tinytext", ColumnFact{NativeType: "tinytext", Collation: "utf8mb4_0900_ai_ci"}, 255},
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
		"code IN ('a1','b2')":      false,
		"code <> ''":               false,
		"code IN ('Active')":       true,
		"code = 'it''s'":           true,
		"code = 'open":             true,
		"other = 'Active'":         false, // no neutral column mentioned
		"UPPER(code) = 'ABC'":      true,
		"code = CHAR(65)":          true,
		"code = 0x41":              true,
		"code = x'41'":             true,
		"code < 'm'":               true,
		"code BETWEEN 'a' AND 'm'": true,
		"code LIKE 'a%'":           true,
		"code IS NOT NULL AND (code = 'a1' OR code <> 'b2')": false,
		"code IN ('a1', NULL)":                               false,
		"((code)::text = ANY ((ARRAY['a1'::character varying, 'b2'::character varying])::text[]))":         false,
		"CHECK (((code)::text = ANY ((ARRAY['a1'::character varying, 'b2'::character varying])::text[])))": false,
		"CHECK ((code)::text ~~ 'a%'::text)": true,
	} {
		c.Tables[0].Objects = []CatalogObject{{Kind: CheckObject, Name: "ck", Definition: definition, Enabled: true, Trusted: true}}
		found := false
		for _, g := range assessFacts(c) {
			found = found || g.Reason == "text_predicate_outside_neutral_scope"
		}
		if found != gap {
			t.Errorf("check %q: literal gap %v", definition, found)
		}
	}
}

// neutralCommerce replaces the commerce catalog's display name with a
// bounded neutral column under an allowlisted collation.
func neutralCommerce(engine, namespace string) Catalog {
	c := commerceCatalog(engine, namespace)
	col := &c.Tables[0].ColumnFacts[2]
	switch engine {
	case "postgres":
		col.NativeType, col.Length, col.Collation = "character varying(40)", pointer(40), "other:default"
	case "mssql":
		col.NativeType, col.Length, col.Collation = "nvarchar", pointer(80), "SQL_Latin1_General_CP1_CI_AS"
	case "mysql":
		col.NativeType, col.Length, col.Collation = "varchar(40)", pointer(40), "utf8mb4_0900_ai_ci"
	}
	c.Description = describeCatalog(c)
	return c
}

// neutralReadBack is how SMT's single-byte scratch rebuild of a bounded
// neutral column reads back from the catalog.
func neutralReadBack(c Catalog) Catalog {
	back := cloneCatalog(c)
	col := &back.Tables[0].ColumnFacts[2]
	switch c.Engine {
	case "postgres":
		col.Collation = "pg_catalog.C"
	case "mssql":
		col.NativeType, col.Length, col.Collation = "varchar", pointer(40), sqlServerTextCollation
	case "mysql":
		col.Collation = "ascii_bin"
	}
	back.Description = describeCatalog(back)
	return back
}

// TestNeutralTextRoundTrip renders each engine's source copy of a neutral
// column, parses it against every source engine, and compares the scratch
// read-back. It also pins the declarations the translator is told to write
// and refuses a language-tailored collation.
func TestNeutralTextRoundTrip(t *testing.T) {
	translated := map[string][2]string{
		"postgres": {`VARCHAR(40) COLLATE pg_catalog."C"`, "VARCHAR(40)"},
		"mssql":    {"VARCHAR(40) COLLATE " + sqlServerTextCollation, "NVARCHAR(40)"},
		"mysql":    {"VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin", "VARCHAR(40)"},
	}
	tailored := map[string]string{
		"postgres": "", "mssql": "VARCHAR(40) COLLATE Hungarian_CI_AS",
		"mysql": "VARCHAR(40) COLLATE utf8mb4_hu_0900_ai_ci",
	}
	for _, cell := range QualificationMatrix() {
		t.Run(cell.Source+"_to_"+cell.Target, func(t *testing.T) {
			src, dst := neutralCommerce(cell.Source, "source"), neutralCommerce(cell.Target, "target")
			if len(assessFacts(src)) != 0 || !typedPairAllowed(src, cell.Target) {
				t.Fatalf("neutral commerce catalog refused: %v", assessFacts(src))
			}
			req := commerceRequest(t, cell, dst.Profile.Version)
			names, err := FreezeNames(src, req.TargetProfile, req.TargetOverrides)
			if err != nil {
				t.Fatal(err)
			}
			sql := commerceDDL(t, dst)
			if _, err := parseScratchDDL(ValidationRequest{Catalog: src, Names: names, Script: sql}); err != nil {
				t.Fatalf("source copy refused: %v\n%s", err, sql)
			}
			forms := translated[cell.Target]
			candidate := strings.Replace(sql, forms[0], forms[1], 1)
			if candidate == sql {
				t.Fatalf("source copy lacks %s:\n%s", forms[0], sql)
			}
			if _, err := parseScratchDDL(ValidationRequest{Catalog: src, Names: names, Script: candidate}); err != nil {
				t.Fatalf("translator form refused: %v", err)
			}
			if bad := tailored[cell.Target]; bad != "" {
				candidate = strings.Replace(sql, forms[0], bad, 1)
				if _, err := parseScratchDDL(ValidationRequest{Catalog: src, Names: names, Script: candidate}); err == nil {
					t.Fatalf("tailored collation accepted: %s", bad)
				}
			}
			build, err := compareScratchCatalog(src, neutralReadBack(dst), names, cell.Source != cell.Target, nil)
			if err != nil || build.Fidelity != FidelityPass {
				t.Fatalf("unexpected readback %+v / %v", build, err)
			}
		})
	}
}

// TestNeutralKeysAndReferences pins the cross-engine key caps and the
// reference rule for neutral destinations.
func TestNeutralKeysAndReferences(t *testing.T) {
	key := func(length int64, collation string) Catalog {
		return Catalog{Engine: "mysql", Tables: []Table{{Name: "t", Columns: []string{"a", "b"},
			ColumnFacts: []ColumnFact{
				{Name: "a", Ordinal: 1, NativeType: fmt.Sprintf("varchar(%d)", length), Length: pointer(length), Collation: collation},
				{Name: "b", Ordinal: 2, NativeType: "text", Collation: collation}},
			Objects: []CatalogObject{{Kind: PrimaryObject, Name: "pk", Columns: []string{"a"}, Enabled: true, Trusted: true}}}}}
	}
	if !typedPairAllowed(key(400, "utf8mb4_general_ci"), "mssql") {
		t.Fatal("400-character neutral key refused")
	}
	if typedPairAllowed(key(401, "utf8mb4_general_ci"), "mssql") {
		t.Fatal("oversized neutral key admitted across engines")
	}
	if !typedPairAllowed(key(401, "utf8mb4_general_ci"), "mysql") {
		t.Fatal("same-engine key refused")
	}
	c := key(40, "utf8mb4_general_ci")
	c.Tables[0].Objects[0].Columns = []string{"b"}
	if typedPairAllowed(c, "postgres") {
		t.Fatal("unbounded neutral key admitted across engines")
	}
	if _, ok := columnTypedShape("mysql", ColumnFact{NativeType: "varchar(40)", Length: pointer(40), Collation: "utf8mb4_hu_0900_ai_ci"}); ok {
		t.Fatal("language-tailored collation admitted")
	}
	if _, ok := columnTypedShape("postgres", ColumnFact{NativeType: "text", Collation: "nondeterministic:ci"}); ok {
		t.Fatal("nondeterministic PostgreSQL collation admitted")
	}

	c = key(40, "utf8mb4_general_ci")
	c.Version = CatalogVersion
	c.Tables = append(c.Tables, Table{Name: "p", Columns: []string{"short", "long", "bin"}, ColumnFacts: []ColumnFact{
		{Name: "short", Ordinal: 1, NativeType: "varchar(10)", Length: pointer(10), Collation: "utf8mb4_general_ci"},
		{Name: "long", Ordinal: 2, NativeType: "varchar(80)", Length: pointer(80), Collation: "utf8mb4_general_ci"},
		{Name: "bin", Ordinal: 3, NativeType: "longtext", Collation: mysqlTextCollation}}})
	for column, want := range map[string]bool{"short": true, "long": false, "bin": false} {
		got := referenceTypeAllowed(c, c.Tables[0], "a", Value{Kind: Reference, From: "p", Column: column})
		if got != want {
			t.Errorf("reference from %s into neutral varchar(40): got %v", column, got)
		}
	}
}
