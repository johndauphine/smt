package migration

import (
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/ddl"
	"github.com/johndauphine/smt/internal/driver"
)

// TestBooleanShapes pins which native columns hold the boolean domain:
// PostgreSQL boolean, SQL Server bit and MySQL's signed tinyint(1).
func TestBooleanShapes(t *testing.T) {
	cases := []struct {
		engine string
		col    ColumnFact
		want   bool
	}{
		{"postgres", ColumnFact{NativeType: "boolean"}, true},
		{"mssql", ColumnFact{NativeType: "bit"}, true},
		{"mysql", ColumnFact{NativeType: "tinyint(1)"}, true},
		{"mysql", ColumnFact{NativeType: "tinyint(1) unsigned", Unsigned: true}, false},
		{"mysql", ColumnFact{NativeType: "tinyint(1)", Unsigned: true}, false},
		{"mysql", ColumnFact{NativeType: "tinyint"}, false},
		{"mysql", ColumnFact{NativeType: "bit(1)"}, false},
		{"postgres", ColumnFact{NativeType: "bit"}, false},
		{"mssql", ColumnFact{NativeType: "bit", Computed: "[a]&[b]"}, false},
	}
	for _, c := range cases {
		shape, ok := columnTypedShape(c.engine, c.col)
		if got := ok && shape.kind == Boolean; got != c.want {
			t.Errorf("%s %q: boolean %v, want %v", c.engine, c.col.NativeType, got, c.want)
		}
	}
	for _, text := range []string{"true", "false"} {
		v, err := nativeValue(Value{Kind: Boolean, Text: text})
		if err != nil || v != (text == "true") {
			t.Errorf("native %q: %v %v", text, v, err)
		}
	}
	for _, text := range []string{"TRUE", "1", "t", ""} {
		if typedLexical(Boolean, text) {
			t.Errorf("%q accepted as a boolean", text)
		}
	}
}

// TestBooleanDefaults pins boolean literal defaults in each engine's
// catalog spelling, and their round trip through the deterministic
// renderer for every source and target pair.
func TestBooleanDefaults(t *testing.T) {
	shape := typedShape{kind: Boolean}
	cases := []struct{ engine, raw, label string }{
		{"postgres", "true", "boolean:true"},
		{"postgres", "false", "boolean:false"},
		{"mssql", "((1))", "boolean:true"},
		{"mssql", "((0))", "boolean:false"},
		{"mysql", "1", "boolean:true"},
		{"mysql", "0", "boolean:false"},
		{"mysql", "2", ""},
		{"mssql", "('1')", ""},
		{"postgres", "NULL::boolean", ""},
	}
	for _, c := range cases {
		class, ok := typedDefault(c.engine, shape, c.raw)
		if ok != (c.label != "") || ok && class.label != c.label {
			t.Errorf("%s %q: got %q %v, want %q", c.engine, c.raw, class.label, ok, c.label)
		}
		if !ok {
			continue
		}
		for _, target := range []string{"postgres", "mssql", "mysql"} {
			sql, err := typedDefaultSQL(target, shape, class)
			if err != nil {
				t.Fatal(err)
			}
			if back, ok := typedDefault(target, shape, sql); !ok || back.label != c.label {
				t.Errorf("%s->%s source copy %q read back as %q", c.engine, target, sql, back.label)
			}
			col, err := programTypedColumn(c.engine, shape, driver.Column{Name: "c", HasDefault: true, DefaultExpression: c.raw})
			if err != nil {
				t.Fatal(err)
			}
			renderer, err := ddl.NewRenderer(target, "", "fail")
			if err != nil {
				t.Fatal(err)
			}
			renderer = renderer.WithSource(c.engine).WithStrictExpressions()
			sql, err = renderer.ColumnDefault(col)
			if err != nil {
				t.Fatalf("%s->%s render: %v", c.engine, target, err)
			}
			if back, ok := typedDefault(target, shape, sql); !ok || back.label != c.label {
				t.Errorf("%s->%s renderer %q read back as %q", c.engine, target, sql, back.label)
			}
			// The rendered type must read back as the target's boolean.
			typ, err := renderer.ColumnType(col)
			if err != nil {
				t.Fatal(err)
			}
			native := strings.ToLower(typ)
			if target == "mysql" && native == "boolean" {
				native = "tinyint(1)" // MySQL's catalog reports BOOLEAN as tinyint(1)
			}
			if !booleanColumn(target, ColumnFact{NativeType: native}) {
				t.Errorf("%s->%s renders type %q, not the target boolean", c.engine, target, typ)
			}
		}
	}
}

// TestBooleanDeclarations pins the parser: each engine's boolean
// declaration is the boolean domain, and nothing else is.
func TestBooleanDeclarations(t *testing.T) {
	cases := []struct {
		engine, decl string
		ok           bool
	}{
		{"postgres", "BOOLEAN", true},
		{"mssql", "BIT", true},
		{"mysql", "TINYINT(1)", true},
		{"mysql", "BOOLEAN", true},
		{"mysql", "TINYINT(1) UNSIGNED", false},
		{"mysql", "BIT", false},
		{"postgres", "BIT", false},
		{"mssql", "BOOLEAN", false},
	}
	for _, c := range cases {
		tokens, err := lexScratchDDL(c.engine, c.decl)
		if err != nil {
			t.Fatal(err)
		}
		p := &scratchParser{engine: c.engine, tokens: tokens}
		kind, err := p.columnType()
		ok := err == nil && kind == string(Boolean) && (p.i == len(p.tokens))
		if ok != c.ok {
			t.Errorf("%s %q: kind %q err %v, want boolean %v", c.engine, c.decl, kind, err, c.ok)
		}
	}
}
