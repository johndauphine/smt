package expr

// Project only the closed expression tree. Prove that result precision,
// operand bindings and meaningful casts survive a dialect change.

import (
	"strings"
	"testing"
)

func TestGeneratedProjection(t *testing.T) {
	input := func(n string) (bool, bool) { return n == "price" || n == "quantity", true }
	quote := func(n string) string { return "[" + n + "]" }
	original, err := ParseGenerated(`price * (quantity / (100)::numeric)`, Postgres, input)
	if err != nil {
		t.Fatal(err)
	}
	target, err := original.ProjectGenerated(MSSQL)
	if err != nil {
		t.Fatal(err)
	}
	def, err := target.Definition(MSSQL, "[total]", "DECIMAL(15,2)", true, true, quote)
	if err != nil || def != "[total] AS (CONVERT(DECIMAL(15,2), ([price] * ([quantity] / 100)))) PERSISTED" {
		t.Fatal(def, err)
	}
	if !strings.Contains(original.SQL(quote), "::numeric") {
		t.Fatal("source cast lost")
	}
	for _, raw := range []string{"(quantity)::numeric * price", "(quantity + price)::numeric"} {
		g, err := ParseGenerated(raw, Postgres, input)
		if err == nil {
			if _, err = g.ProjectGenerated(MySQL); err == nil {
				t.Fatal("discarded a nonliteral cast", raw)
			}
		}
	}
}

func TestGeneratedIntegerDivisionProjection(t *testing.T) {
	for _, raw := range []string{
		"price * ((1)::numeric / (2)::numeric)",
		"price * (units / (2)::numeric)",
		"price * ((1)::numeric / units)",
		"price * (units / 2)",
	} {
		g, err := ParseGenerated(raw, Postgres, func(n string) (bool, bool) { return n == "units" || n == "price", n == "price" })
		if err != nil {
			t.Fatal(err)
		}
		if _, err := g.ProjectGenerated(MSSQL); err == nil {
			t.Errorf("unproven division projected: %s", raw)
		}
	}
}

func TestGeneratedProjectionDeparsers(t *testing.T) {
	input := func(n string) bool { return n == "first_name" || n == "last_name" }
	for engine, raw := range map[string]string{
		Postgres: "(((first_name)::text || ' '::text) || (last_name)::text)",
		MSSQL:    "(concat([first_name],' ',[last_name]))",
	} {
		g, err := ParseGeneratedText(raw, engine, input)
		if err != nil {
			t.Fatal(err)
		}
		g, err = g.ProjectGenerated(MySQL)
		if err != nil || g.SQL(func(n string) string { return n }) != "CONCAT(first_name, ' ', last_name)" {
			t.Fatal(g, err)
		}
		for _, bad := range []string{strings.Replace(raw, "first_name", "extra", 1), strings.Replace(raw, "' '", "'  '", 1), raw + " + 1"} {
			if _, err = ParseGeneratedText(bad, engine, input); err == nil {
				t.Fatal("accepted", bad)
			}
		}
	}
}
