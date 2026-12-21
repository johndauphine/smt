package migration

import (
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/ddl"
	"github.com/johndauphine/smt/internal/driver"
)

// TestOffsetTimestampValues pins the offset timestamp lexical form and its
// comparison as an instant.
func TestOffsetTimestampValues(t *testing.T) {
	canonical := map[string]string{
		"2024-02-29T23:30:00.5+05:30": "2024-02-29T18:00:00.5Z",
		"2024-02-29T18:00:00.500Z":    "2024-02-29T18:00:00.5Z",
		"2024-01-01T00:00:00-14:00":   "2024-01-01T14:00:00Z",
		"0001-01-01T00:00:00Z":        "0001-01-01T00:00:00Z",
	}
	for in, want := range canonical {
		if !typedLexical(OffsetTimestamp, in) {
			t.Errorf("%q refused", in)
		}
		if got := canonicalTyped(Value{Kind: OffsetTimestamp, Text: in}).Text; got != want {
			t.Errorf("%q canonical %q, want %q", in, got, want)
		}
	}
	for _, in := range []string{
		"2024-01-01T00:00:00",           // no offset
		"2024-01-01 00:00:00Z",          // space separator
		"2024-01-01T00:00:00+14:01",     // beyond ±14:00
		"2024-01-01T00:00:00+0530",      // offset without colon
		"2024-01-01T00:00:00+05:60",     // invalid minutes
		"2024-01-01T00:00:00.12345678Z", // beyond SQL Server precision
		"2024-02-30T00:00:00Z",          // not a calendar date
		"9999-12-31T23:00:00-05:00",     // past year 9999 in UTC
		"0001-01-01T00:00:00+01:00",     // before year 0001 in UTC
		"2024-01-01T00:00:00z",          // lowercase zone
		"2024-01-01T00:00:00+05:30 ",    // trailing space
	} {
		if typedLexical(OffsetTimestamp, in) {
			t.Errorf("%q accepted", in)
		}
	}
	// Two spellings of one instant observe alike.
	pg, ok1 := typedObservation(OffsetTimestamp, "2024-02-29 18:00:00.5")
	ms, ok2 := typedObservation(OffsetTimestamp, "2024-02-29T18:00:00.500000")
	if !ok1 || !ok2 || pg != ms || pg != canonicalTyped(Value{Kind: OffsetTimestamp, Text: "2024-02-29T23:30:00.5+05:30"}) {
		t.Errorf("observations %v %v, %v %v", pg, ok1, ms, ok2)
	}
}

// TestOffsetTimestampShapes pins the shapes, the declarations the parser
// accepts, the renderer's mapping between the two engines, and the
// refusal of MySQL targets.
func TestOffsetTimestampShapes(t *testing.T) {
	scale := func(n int64) *int64 { return &n }
	pg := ColumnFact{NativeType: "timestamp(3) with time zone", TimeScale: scale(3)}
	ms := ColumnFact{NativeType: "datetimeoffset", TimeScale: scale(3)}
	for engine, col := range map[string]ColumnFact{"postgres": pg, "mssql": ms} {
		shape, ok := columnTypedShape(engine, col)
		if !ok || shape.kind != OffsetTimestamp || shape.timeScale != 3 {
			t.Fatalf("%s shape %+v %v", engine, shape, ok)
		}
		program, err := programTypedColumn(engine, shape, driver.Column{Name: "c"})
		if err != nil {
			t.Fatal(err)
		}
		for _, target := range []string{"postgres", "mssql"} {
			renderer, err := ddl.NewRenderer(target, "", "fail")
			if err != nil {
				t.Fatal(err)
			}
			typ, err := renderer.WithSource(engine).WithStrictExpressions().ColumnType(program)
			if err != nil {
				t.Fatalf("%s->%s: %v", engine, target, err)
			}
			// Read the rendered type back as the target catalog reports it.
			native := strings.ToLower(typ)
			if target == "mssql" {
				native = strings.TrimSuffix(native, "(3)")
			}
			back, ok := columnTypedShape(target, ColumnFact{NativeType: native, TimeScale: scale(3)})
			if !ok || back != shape {
				t.Errorf("%s->%s renders %q, read back %+v %v", engine, target, typ, back, ok)
			}
		}
	}
	for _, col := range []ColumnFact{
		{NativeType: "datetimeoffset", TimeScale: scale(8)},
		{NativeType: "timestamp with time zone", TimeScale: scale(6), Collation: "x"},
	} {
		if _, ok := columnTypedShape("mssql", col); ok && col.Collation == "" {
			t.Errorf("%+v admitted", col)
		}
	}
	decls := []struct {
		engine, decl string
		ok           bool
	}{
		{"postgres", "TIMESTAMP(3) WITH TIME ZONE", true},
		{"postgres", "TIMESTAMPTZ(3)", true},
		{"postgres", "TIMESTAMPTZ", true},
		{"mssql", "DATETIMEOFFSET(3)", true},
		{"mssql", "DATETIMEOFFSET", false},
		{"mssql", "DATETIMEOFFSET(7)", false},
		{"mysql", "TIMESTAMP(3)", false},
		{"postgres", "TIME(3) WITH TIME ZONE", false},
	}
	for _, c := range decls {
		tokens, err := lexScratchDDL(c.engine, c.decl)
		if err != nil {
			t.Fatal(err)
		}
		p := &scratchParser{engine: c.engine, tokens: tokens}
		kind, err := p.columnType()
		ok := err == nil && kind == string(OffsetTimestamp) && p.i == len(p.tokens)
		if ok != c.ok {
			t.Errorf("%s %q: kind %q err %v, want offset %v", c.engine, c.decl, kind, err, c.ok)
		}
	}
	// Only native instant clocks are admitted on offset columns.
	shape, _ := columnTypedShape("postgres", pg)
	for _, raw := range []string{"localtimestamp", "getdate()", "'2000-01-01 00:00:00+00'::timestamp with time zone"} {
		if _, ok := typedDefault("postgres", shape, raw); ok {
			t.Errorf("default %q admitted on an offset column", raw)
		}
	}
	c := neutralCommerce("postgres", "source")
	c.Tables[0].ColumnFacts = append(c.Tables[0].ColumnFacts, ColumnFact{Name: "seen_at", NativeType: "timestamp(3) with time zone", TimeScale: scale(3), Nullable: true})
	if typedPairAllowed(c, "mysql") || !typedPairAllowed(c, "mssql") {
		t.Errorf("pair refusal: mysql %v mssql %v", typedPairAllowed(c, "mysql"), typedPairAllowed(c, "mssql"))
	}
}
