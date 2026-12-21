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
		{"postgres", ColumnFact{NativeType: "character(256)", Length: pointer(256), Collation: "other:default"}, false, 0, ""},
		{"postgres", ColumnFact{NativeType: "character varying(8001)", Length: pointer(8001), Collation: "other:default"}, false, 0, ""},
		{"postgres", ColumnFact{NativeType: "text", Collation: ""}, false, 0, ""},
		{"mssql", ColumnFact{NativeType: "nvarchar", Length: pointer(40), Collation: "SQL_Latin1_General_CP1_CI_AS"}, true, 20, "nvarchar"},
		{"mssql", ColumnFact{NativeType: "nvarchar", Length: pointer(-1), Collation: "SQL_Latin1_General_CP1_CI_AS"}, true, -1, "nvarchar"},
		{"mssql", ColumnFact{NativeType: "varchar", Length: pointer(15), Collation: "Latin1_General_CI_AS"}, true, 15, "varchar"},
		{"mssql", ColumnFact{NativeType: "nvarchar", Length: pointer(41), Collation: "Latin1_General_CI_AS"}, false, 0, ""},
		{"mssql", ColumnFact{NativeType: "nchar", Length: pointer(10), Collation: "Latin1_General_CI_AS"}, false, 0, ""},
		{"mssql", ColumnFact{NativeType: "ntext", Length: pointer(16), Collation: "Latin1_General_CI_AS"}, false, 0, ""},
		{"mysql", ColumnFact{NativeType: "varchar(50)", Length: pointer(50), Collation: "utf8mb4_0900_ai_ci"}, true, 50, "varchar"},
		{"mysql", ColumnFact{NativeType: "mediumtext", Collation: "utf8mb4_0900_ai_ci"}, true, -1, "mediumtext"},
		{"mysql", ColumnFact{NativeType: "char(256)", Length: pointer(256), Collation: "utf8mb4_0900_ai_ci"}, false, 0, ""},
		{"mysql", ColumnFact{NativeType: "enum('a','b')", Length: pointer(2), Collation: "utf8mb4_0900_ai_ci"}, false, 0, ""},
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
		"CHECK ((code)::text ~~ 'a%'::text)":          true,
		"((code)::cid = 'a1'::text)":                  true,
		"((code)::integer = '5'::integer)":            true,
		"((code)::\"char\" = 'a')":                    true,
		"((code)::public.cid = 'a1'::text)":           true,
		"((code)::text IS NULL)":                      false,
		"((code)::character varying IN ('a1', 'b2'))": false,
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
		col.Collation = sqlServerTextCollation
	case "mysql":
		col.Collation = mysqlTextCollation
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
		"mssql":    {"NVARCHAR(40) COLLATE " + sqlServerTextCollation, "NVARCHAR(40)"},
		"mysql":    {"VARCHAR(40) CHARACTER SET utf8mb4 COLLATE " + mysqlTextCollation, "VARCHAR(40) CHARACTER SET utf8mb4"},
	}
	tailored := map[string]string{
		"postgres": "", "mssql": "NVARCHAR(40) COLLATE Hungarian_CI_AS",
		"mysql": "VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_hu_0900_ai_ci",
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
	if !typedPairAllowed(key(450, "utf8mb4_general_ci"), "mssql") {
		t.Fatal("450-character neutral key refused")
	}
	if typedPairAllowed(key(451, "utf8mb4_general_ci"), "mssql") {
		t.Fatal("oversized neutral key admitted across engines")
	}
	if !typedPairAllowed(key(451, "utf8mb4_general_ci"), "mysql") {
		t.Fatal("same-engine key refused")
	}
	// Other key columns count at 17 bytes each: 441 characters and one
	// more column fit 900 bytes, 442 do not.
	for length, want := range map[int64]bool{441: true, 442: false} {
		c := key(length, "utf8mb4_general_ci")
		c.Tables[0].Columns = append(c.Tables[0].Columns, "n")
		c.Tables[0].ColumnFacts = append(c.Tables[0].ColumnFacts, ColumnFact{Name: "n", Ordinal: 3, NativeType: "bigint", Precision: pointer(19), Scale: pointer(0)})
		c.Tables[0].Objects[0].Columns = []string{"a", "n"}
		if typedPairAllowed(c, "postgres") != want {
			t.Errorf("composite key with %d neutral characters: want %v", length, want)
		}
	}
	// MySQL rows hold 65,535 bytes: sixteen 1000-character utf8mb4
	// columns exceed the neutral budget on a MySQL target only.
	wide := key(40, "utf8mb4_general_ci")
	wide.Tables[0].Objects = nil
	for i := range 16 {
		name := fmt.Sprintf("w%d", i)
		wide.Tables[0].Columns = append(wide.Tables[0].Columns, name)
		wide.Tables[0].ColumnFacts = append(wide.Tables[0].ColumnFacts, ColumnFact{Name: name, Ordinal: 3 + i, NativeType: "varchar(1000)", Length: pointer(1000), Collation: "utf8mb4_general_ci"})
	}
	wide.Engine = "postgres"
	for i := range wide.Tables[0].ColumnFacts {
		col := &wide.Tables[0].ColumnFacts[i]
		if col.Length != nil {
			col.NativeType, col.Collation = fmt.Sprintf("character varying(%d)", *col.Length), "other:default"
		} else {
			col.Collation = "other:default"
		}
	}
	if typedPairAllowed(wide, "mysql") || !typedPairAllowed(wide, "mssql") {
		t.Fatal("MySQL neutral row budget not applied to MySQL targets only")
	}
	// MySQL indexes each foreign key: 769 neutral characters exceed its
	// 3072-byte key at four bytes a character; other targets do not index.
	fk := key(769, "other:default")
	fk.Engine = "postgres"
	fk.Tables[0].ColumnFacts[0].NativeType = "character varying(769)"
	fk.Tables[0].Objects = []CatalogObject{{Kind: ForeignObject, Name: "fk", Columns: []string{"a"}, Enabled: true, Trusted: true}}
	if typedPairAllowed(fk, "mysql") || !typedPairAllowed(fk, "postgres") {
		t.Fatal("MySQL foreign key index budget not applied to MySQL targets only")
	}
	c := key(40, "utf8mb4_general_ci")
	c.Tables[0].Objects[0].Columns = []string{"b"}
	if typedPairAllowed(c, "postgres") {
		t.Fatal("unbounded neutral key admitted across engines")
	}
	if _, ok := columnTypedShape("mysql", ColumnFact{NativeType: "varchar(40)", Length: pointer(40), Collation: "utf8mb4_hu_0900_ai_ci"}); ok {
		t.Fatal("language-tailored collation admitted")
	}
	if _, ok := columnTypedShape("mssql", ColumnFact{NativeType: "varchar", Length: pointer(40), Collation: "SQL_Latin1_General_CP1250_CI_AS"}); ok {
		t.Fatal("non-1252 SQL Server code page admitted")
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

// unboundedNeutralCommerce gives the commerce display name an unbounded
// neutral declaration: PostgreSQL text, SQL Server nvarchar(max) and MySQL
// TEXT (the smallest unbounded tier).
func unboundedNeutralCommerce(engine, namespace string) Catalog {
	c := commerceCatalog(engine, namespace)
	col := &c.Tables[0].ColumnFacts[2]
	switch engine {
	case "postgres":
		col.NativeType, col.Length, col.Collation = "text", nil, "other:default"
	case "mssql":
		col.NativeType, col.Length, col.Collation = "nvarchar", pointer(-1), "Latin1_General_CI_AS"
	case "mysql":
		col.NativeType, col.Length, col.Collation = "text", nil, "utf8mb4_0900_ai_ci"
	}
	c.Description = describeCatalog(c)
	return c
}

// TestNeutralCandidateFidelity pins the candidate rules that keep a
// neutral declaration from narrowing the source column: the repertoire
// must stay multi-byte, an unbounded column keeps at least its capacity
// tier, a binary text source refuses a neutral declaration, and a read-back
// under a collation outside the allowlist fails the comparison.
func TestNeutralCandidateFidelity(t *testing.T) {
	parse := func(src, dst Catalog, cell QualificationCell, from, to string) error {
		t.Helper()
		req := commerceRequest(t, cell, dst.Profile.Version)
		names, err := FreezeNames(src, req.TargetProfile, req.TargetOverrides)
		if err != nil {
			t.Fatal(err)
		}
		sql := commerceDDL(t, dst)
		candidate := strings.Replace(sql, from, to, 1)
		if candidate == sql {
			t.Fatalf("source copy lacks %s:\n%s", from, sql)
		}
		_, err = parseScratchDDL(ValidationRequest{Catalog: src, Names: names, Script: candidate})
		return err
	}
	bounded := map[string]string{
		"postgres": `VARCHAR(40) COLLATE pg_catalog."C"`,
		"mssql":    "NVARCHAR(40) COLLATE " + sqlServerTextCollation,
		"mysql":    "VARCHAR(40) CHARACTER SET utf8mb4 COLLATE " + mysqlTextCollation,
	}
	unbounded := map[string]string{
		"postgres": `TEXT COLLATE pg_catalog."C"`,
		"mssql":    "NVARCHAR(MAX) COLLATE " + sqlServerTextCollation,
		"mysql":    "LONGTEXT CHARACTER SET utf8mb4 COLLATE " + mysqlTextCollation,
	}
	for _, cell := range QualificationMatrix() {
		t.Run(cell.Source+"_to_"+cell.Target, func(t *testing.T) {
			src, dst := neutralCommerce(cell.Source, "source"), neutralCommerce(cell.Target, "target")
			narrow := map[string][]string{
				// A UTF-8 VARCHAR(n) counts bytes, utf8mb3 lacks four-byte
				// characters and TINYTEXT holds 255 bytes.
				"mssql": {"VARCHAR(40)", "VARCHAR(40) COLLATE SQL_Latin1_General_CP1_CI_AS",
					"VARCHAR(40) COLLATE Latin1_General_100_CI_AS_SC_UTF8"},
				"mysql": {"VARCHAR(40)", "VARCHAR(40) CHARACTER SET latin1", "VARCHAR(40) COLLATE latin1_swedish_ci",
					"VARCHAR(40) CHARACTER SET utf8mb3", "VARCHAR(40) COLLATE utf8mb3_general_ci", "TINYTEXT CHARACTER SET utf8mb4"},
			}[cell.Target]
			for _, form := range narrow {
				if err := parse(src, dst, cell, bounded[cell.Target], form); err == nil {
					t.Errorf("single-byte candidate accepted for a multi-byte source: %s", form)
				}
			}

			src, dst = unboundedNeutralCommerce(cell.Source, "source"), unboundedNeutralCommerce(cell.Target, "target")
			forms := map[string]map[string]bool{
				"postgres": {"TEXT": true},
				"mssql":    {"NVARCHAR(MAX)": true, "VARCHAR(MAX)": false},
				"mysql": {"LONGTEXT CHARACTER SET utf8mb4": true, "TEXT CHARACTER SET utf8mb4": cell.Source == "mysql",
					"MEDIUMTEXT CHARACTER SET utf8mb4": cell.Source == "mysql", "LONGTEXT CHARACTER SET latin1": false},
			}[cell.Target]
			for form, want := range forms {
				if err := parse(src, dst, cell, unbounded[cell.Target], form); (err == nil) != want {
					t.Errorf("unbounded candidate %s: accepted %v, want %v (%v)", form, err == nil, want, err)
				}
			}

			// A binary text source column keeps its pinned declaration.
			src, dst = commerceCatalog(cell.Source, "source"), commerceCatalog(cell.Target, "target")
			plain := map[string]string{"postgres": "TEXT", "mssql": "NVARCHAR(MAX)", "mysql": "LONGTEXT CHARACTER SET utf8mb4"}[cell.Target]
			if err := parse(src, dst, cell, unbounded[cell.Target], plain); err == nil {
				t.Errorf("neutral declaration accepted for a binary text source: %s", plain)
			}
		})
	}

	// A single-byte source accepts a wider declaration but not a length in
	// UTF-8 bytes, which holds fewer accented characters; an ASCII source
	// accepts both.
	for _, cell := range QualificationMatrix() {
		if cell.Source == "postgres" || cell.Target == "postgres" {
			continue
		}
		for _, charset := range []string{"latin1", "ascii"} {
			src := neutralCommerce(cell.Source, "source")
			col := &src.Tables[0].ColumnFacts[2]
			switch cell.Source {
			case "mssql":
				if charset == "ascii" {
					continue // SQL Server has no ASCII-only column type
				}
				col.NativeType, col.Length, col.Collation = "varchar", pointer(40), "Latin1_General_CI_AS"
			case "mysql":
				col.Collation = map[string]string{"latin1": "latin1_swedish_ci", "ascii": "ascii_general_ci"}[charset]
			}
			src.Description = describeCatalog(src)
			dst := neutralCommerce(cell.Target, "target")
			forms := map[string]map[string]bool{
				"mssql": {"VARCHAR(40) COLLATE Latin1_General_100_CI_AS_SC_UTF8": charset == "ascii", "NVARCHAR(40)": true},
				"mysql": {"TINYTEXT CHARACTER SET utf8mb4": charset == "ascii", "VARCHAR(40) CHARACTER SET utf8mb4": true},
			}[cell.Target]
			for form, want := range forms {
				if err := parse(src, dst, cell, bounded[cell.Target], form); (err == nil) != want {
					t.Errorf("%s %s source, candidate %s: accepted %v, want %v (%v)", cell.Source, charset, form, err == nil, want, err)
				}
			}
		}
	}

	// A latin1 TINYTEXT counts characters, so it refuses a UTF-8 byte
	// length; a utf8mb4 TINYTEXT counts the same bytes and accepts it.
	for collation, want := range map[string]bool{"latin1_swedish_ci": false, "utf8mb4_0900_ai_ci": true} {
		col := ColumnFact{NativeType: "tinytext", Collation: collation}
		shape, ok := columnTypedShape("mysql", col)
		if !ok {
			t.Fatalf("tinytext under %s not typed", collation)
		}
		if got := neutralDeclFits("mysql", col, shape, neutralDecl{rep: repUnicode, bytes: true}); got != want {
			t.Errorf("tinytext under %s against a UTF-8 byte length: got %v, want %v", collation, got, want)
		}
	}

	// A target read back under a collation outside the allowlist, or a
	// nondeterministic PostgreSQL one, fails the comparison.
	for engine, collation := range map[string]string{
		"postgres": "nondeterministic:ci", "mssql": "Hungarian_CI_AS", "mysql": "utf8mb4_hu_0900_ai_ci",
	} {
		src := neutralCommerce(engine, "source")
		profile := src.Profile
		profile.Namespace = ""
		names, err := FreezeNames(src, profile, nil)
		if err != nil {
			t.Fatal(err)
		}
		back := neutralReadBack(src)
		back.Tables[0].ColumnFacts[2].Collation = collation
		back.Description = describeCatalog(back)
		if build, err := compareScratchCatalog(src, back, names, false, nil); err == nil && build.Fidelity == FidelityPass {
			t.Errorf("%s read-back under %s passed", engine, collation)
		}
	}

	// A neutral column whose name contains a dot is still recognized.
	c := Catalog{Engine: "mssql", Tables: []Table{{Name: "t", Columns: []string{"a.b"},
		ColumnFacts: []ColumnFact{{Name: "a.b", Ordinal: 1, NativeType: "nvarchar", Length: pointer(20), Collation: "Latin1_General_CI_AS"}}}}}
	if neutralPredicate("mssql", "([a.b]<'m')", neutralColumns("mssql", c.Tables[0])) {
		t.Fatal("ordering predicate on a dotted neutral column admitted")
	}
}

// TestNeutralCheckDescription pins that a catalog with a neutral column is
// described to the model, and that a neutral text CHECK admitted by
// assessFacts is described through the expression IR. Both made the whole
// catalog unsafe for disclosure before (found by the reduced-fixture lab
// run).
func TestNeutralCheckDescription(t *testing.T) {
	for _, engine := range []string{"postgres", "mssql", "mysql"} {
		c := neutralCommerce(engine, "source")
		name := c.Tables[0].ColumnFacts[2].Name
		quoted := dialectFor(engine).QuoteIdentifier(name)
		c.Tables[0].Objects = append(c.Tables[0].Objects, CatalogObject{Kind: CheckObject, Name: "ck_neutral",
			Definition: quoted + " IN ('open', 'closed')", Columns: []string{name}, Enabled: true, Trusted: true})
		c.Description = describeCatalog(c)
		if gaps := assessFacts(c); len(gaps) != 0 {
			t.Fatalf("%s: neutral check reported %v", engine, gaps)
		}
		text, err := hybridDescription(c)
		if err != nil {
			t.Fatalf("%s: description refused: %v", engine, err)
		}
		if !strings.Contains(text, "'open'") || !strings.Contains(text, "'closed'") {
			t.Errorf("%s: description lacks the predicate: %s", engine, text)
		}
		// The scratch copy of the source rebuilds the same check from the IR
		// (a scratch_unavailable stop in the live CRM runs before), and
		// read-back compares it on that rendering.
		profile := c.Profile
		profile.Namespace = ""
		names, err := FreezeNames(c, profile, nil)
		if err != nil {
			t.Fatal(err)
		}
		statements, _, err := renderSourceStatements(c, names, true)
		if err != nil {
			t.Fatalf("%s: source copy refused the check: %v", engine, err)
		}
		var sql strings.Builder
		for _, s := range statements {
			sql.WriteString(s.sql)
		}
		if !strings.Contains(sql.String(), "'open'") || !strings.Contains(sql.String(), "'closed'") {
			t.Errorf("%s: source copy lacks the predicate:\n%s", engine, sql.String())
		}
		identity := func(_, _, name string) (string, bool) { return name, true }
		shape, err := comparisonShape(c, identity, false, nil)
		if err != nil {
			t.Fatalf("%s: read-back shape refused the check: %v", engine, err)
		}
		found := false
		for _, table := range shape {
			for _, object := range table.Objects {
				for _, check := range object.Checks {
					found = found || strings.HasPrefix(check, "expr:") && strings.Contains(check, `s:"open"`)
				}
			}
		}
		if !found {
			t.Errorf("%s: read-back shape lacks the IR check: %+v", engine, shape)
		}
		// A predicate that does not parse closed still refuses disclosure.
		c.Tables[0].Objects[len(c.Tables[0].Objects)-1].Definition = quoted + " IN (SELECT 1)"
		c.Description = describeCatalog(c)
		if _, err := hybridDescription(c); err == nil {
			t.Errorf("%s: an unparsed predicate was described", engine)
		}
	}
}

// TestIRCheckCanonicalStoredForms pins that read-back compares an IR check
// on its canonical form, equal for the text each engine actually stores
// for one predicate, and that out-of-scope predicates refuse (review B1,
// B2 and S1 on the scratch-copy fix).
func TestIRCheckCanonicalStoredForms(t *testing.T) {
	table := func(engine string) Table {
		c := neutralCommerce(engine, "source")
		table := c.Tables[0]
		table.ColumnFacts[2].Name = "status"
		return table
	}
	identity := func(name string) (string, bool) { return name, true }
	want := `in(c:"status";s:"closed",s:"open")`
	stored := map[string][]string{
		"postgres": {
			`CHECK (((status)::text = ANY ((ARRAY['open'::character varying, 'closed'::character varying])::text[])))`,
			`CHECK (((status)::text = ANY (ARRAY[('open'::character varying)::text, ('closed'::character varying)::text])))`,
			`CHECK ((((status)::text = 'open'::text) OR ((status)::text = 'closed'::text)))`,
		},
		"mssql": {`([status]='open' OR [status]='closed')`, `([status]='closed' OR [status]='open')`},
		"mysql": {"(`status` in (_utf8mb4'open',_utf8mb4'closed'))", "(`status` in ('closed','open'))"},
	}
	for engine, forms := range stored {
		for _, form := range forms {
			got, ok := irCheckCanonical(engine, table(engine), form, identity)
			if !ok || got != want {
				t.Errorf("%s %s: canonical %q %v, want %q", engine, form, got, ok, want)
			}
		}
	}
	// A numeric column with an IS NULL alternative, as each engine stores
	// CRM's salary check; and a keyword after a cast.
	numeric := map[string]string{
		"postgres": `CHECK (((credit_limit IS NULL) OR (credit_limit >= (0)::numeric)))`,
		"mssql":    `([credit_limit] IS NULL OR [credit_limit]>=(0.00))`,
		"mysql":    "((`credit_limit` is null) or (`credit_limit` >= 0))",
	}
	for engine, form := range numeric {
		got, ok := irCheckCanonical(engine, table(engine), form, identity)
		if !ok || got != `or(cmp(c:"credit_limit">=n:0) is null(c:"credit_limit"))` {
			t.Errorf("%s %s: canonical %q %v", engine, form, got, ok)
		}
	}
	if _, ok := irCheckCanonical("postgres", table("postgres"), `CHECK (((status)::text IS NOT NULL))`, identity); !ok {
		t.Error("a keyword after a text cast refused")
	}
	// Like-kind temporal columns compare with each other, never a literal.
	dated := neutralCommerce("mssql", "source").Tables[0]
	dated.ColumnFacts = append(dated.ColumnFacts,
		ColumnFact{Name: "issue_date", NativeType: "date"}, ColumnFact{Name: "due_date", NativeType: "date"})
	if got, ok := irCheckCanonical("mssql", dated, `([due_date]>=[issue_date])`, identity); !ok || got != `cmp(c:"due_date">=c:"issue_date")` {
		t.Errorf("date columns: %q %v", got, ok)
	}
	if got, ok := irCheckCanonical("mssql", dated, `([due_date]>='2020-01-01')`, identity); ok {
		t.Errorf("a date literal admitted as %q", got)
	}
	// Numeric arithmetic over columns, and UPPER over text.
	priced := neutralCommerce("mssql", "source").Tables[0]
	priced.ColumnFacts = append(priced.ColumnFacts,
		ColumnFact{Name: "subtotal", NativeType: "decimal(12,2)"}, ColumnFact{Name: "tax", NativeType: "decimal(12,2)"})
	if got, ok := irCheckCanonical("mssql", priced, `([credit_limit]=([subtotal]+[tax]))`, identity); !ok || got != `cmp(c:"credit_limit"=+(c:"subtotal" c:"tax"))` {
		t.Errorf("arithmetic: %q %v", got, ok)
	}
	if got, ok := irCheckCanonical("mssql", priced, `([display_name]=upper([display_name]))`, identity); !ok || got != `cmp(c:"display_name"=upper(c:"display_name"))` {
		t.Errorf("upper: %q %v", got, ok)
	}
	if got, ok := irCheckCanonical("mssql", priced, `([credit_limit]=([subtotal]/[tax]))`, identity); ok {
		t.Errorf("division admitted as %q", got)
	}
	// A term-grammar check and its IR form compare equal: SQL Server
	// stores credit_limit >= 0 inside the numeric term grammar, PostgreSQL
	// adds a ::numeric cast that only the IR fallback reads.
	terms, err := parseCatalogCheck("mssql", table("mssql"), `([credit_limit]>=(0))`)
	if err != nil {
		t.Fatal(err)
	}
	ir, ok := irCheckCanonical("postgres", table("postgres"), `CHECK ((credit_limit >= (0)::numeric))`, identity)
	if !ok || termCanonical("credit_limit", terms[0]) != ir {
		t.Errorf("term %q and IR %q forms differ", termCanonical("credit_limit", terms[0]), ir)
	}
	// A comma inside a literal stays one value.
	got, ok := irCheckCanonical("mssql", table("mssql"), `([status]='a,b' OR [status]='c')`, identity)
	if !ok || got != `in(c:"status";s:"a,b",s:"c")` {
		t.Errorf("comma literal: %q %v", got, ok)
	}
	// Refused: a lossy or truncating cast, a quoted type, bpchar (it
	// ignores trailing spaces), ordering on text, a literal of another
	// class, LIKE, an unknown column and a subquery.
	refused := map[string][]string{
		"postgres": {
			`CHECK (((status)::integer > 5))`,                         // a lossy cast
			`CHECK (((status)::character varying(5) = 'open'::text))`, // a truncating cast
			`CHECK (((credit_limit)::integer = 5))`,
			`CHECK (((status)::"TEXT" = 'open'::text))`,
			`CHECK (((status)::bpchar = 'open'::bpchar))`,
			`CHECK (((status)::text > 'a'::text))`,
			`CHECK ((credit_limit = 'a'::text))`,
			`CHECK ((status ~~ 'o%'::text))`, // LIKE is outside the fallback scope
		},
		"mssql": {`([status]=[missing])`, `([status] IN (SELECT 1))`},
	}
	for engine, forms := range refused {
		for _, form := range forms {
			if got, ok := irCheckCanonical(engine, table(engine), form, identity); ok {
				t.Errorf("%s %s: admitted as %q", engine, form, got)
			}
			if got, ok := irCheckSQL(engine, table(engine), form, identity); ok {
				t.Errorf("%s %s: rendered as %q", engine, form, got)
			}
		}
	}
}
