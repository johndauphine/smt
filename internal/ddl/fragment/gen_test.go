package fragment

import (
	"fmt"
	"math/rand/v2"
	"strings"

	"github.com/johndauphine/smt/internal/ddl/gaps"
)

// generator builds random fragments from the grammar for one target. It
// is loosely typed (numbers, strings, timestamps and predicates) so most
// of what it builds also type-checks on a real engine, which lets the
// engine test tell grammar mistakes from type mismatches.
type generator struct {
	target string
	r      *rand.Rand
	// usedColumn records whether the current fragment refers to a column,
	// so a value that does is generated as a computed column, never as a
	// default (which may name no column).
	usedColumn bool
}

func newGenerator(target string, seed uint64) *generator {
	return &generator{target: target, r: rand.New(rand.NewPCG(seed, 0x5eed))}
}

const genDepth = 3

// fragment returns a random gap kind and a fragment for it.
func (g *generator) fragment() (gaps.Kind, string) {
	g.usedColumn = false
	switch g.r.IntN(5) {
	case 0:
		v := g.value(genDepth)
		if g.usedColumn {
			return gaps.Computed, v
		}
		return gaps.Default, v
	case 1:
		return gaps.Computed, g.value(genDepth)
	case 2:
		return gaps.Check, g.predicate(genDepth)
	case 3:
		if g.target == "mysql" { // no partial indexes
			return gaps.Check, g.predicate(genDepth)
		}
		return gaps.IndexFilter, g.predicate(genDepth)
	default:
		return gaps.Type, g.pick(g.typeNames())
	}
}

func (g *generator) pick(options []string) string { return options[g.r.IntN(len(options))] }

// column renders a column reference, quoted or bare where the target
// allows the bare form.
func (g *generator) column(name string) string {
	g.usedColumn = true
	quoted := name == "Mixed" || name == "user" || g.r.IntN(2) == 0
	if !quoted {
		if g.target == "postgres" && g.r.IntN(2) == 0 {
			return strings.ToUpper(name) // folds back to lower case
		}
		return name
	}
	switch g.target {
	case "postgres":
		return `"` + name + `"`
	case "mssql":
		return "[" + name + "]"
	default:
		return "`" + name + "`"
	}
}

func (g *generator) value(d int) string {
	switch g.r.IntN(3) {
	case 0:
		return g.num(d)
	case 1:
		return g.str(d)
	default:
		return g.time(d)
	}
}

func (g *generator) num(d int) string {
	if d <= 0 || g.r.IntN(4) == 0 {
		switch g.r.IntN(3) {
		case 0:
			return g.pick([]string{"0", "1", "42", "3.25", "0.5", "1000000"})
		case 1:
			return g.column("amount")
		default:
			return g.column("qty")
		}
	}
	d--
	length := map[string]string{"postgres": "length", "mssql": "LEN", "mysql": "CHAR_LENGTH"}[g.target]
	decimalType := map[string]string{"postgres": "numeric(12, 2)", "mssql": "decimal(12, 2)", "mysql": "DECIMAL(12, 2)"}[g.target]
	switch g.r.IntN(10) {
	case 0:
		return "(" + g.num(d) + ")"
	case 1:
		return g.num(d) + " " + g.pick([]string{"+", "-", "*"}) + " " + g.num(d)
	case 2:
		return g.num(d) + " / " + g.pick([]string{"2", "3.5", "100"})
	case 3:
		return "-(" + g.num(d) + ")"
	case 4:
		return fmt.Sprintf("%s(%s)", g.pick([]string{"ABS", "FLOOR", "CEILING"}), g.num(d))
	case 5:
		return fmt.Sprintf("ROUND(%s, %d)", g.num(d), g.r.IntN(4))
	case 6:
		return fmt.Sprintf("%s(%s, %s)", g.pick([]string{"COALESCE", "NULLIF"}), g.num(d), g.num(d))
	case 7:
		return fmt.Sprintf("%s(%s)", length, g.str(d))
	case 8:
		return fmt.Sprintf("CASE WHEN %s THEN %s ELSE %s END", g.predicate(d), g.num(d), g.num(d))
	default:
		return fmt.Sprintf("CAST(%s AS %s)", g.num(d), decimalType)
	}
}

func (g *generator) str(d int) string {
	if d <= 0 || g.r.IntN(4) == 0 {
		switch g.r.IntN(3) {
		case 0:
			return g.pick([]string{"''", "'a'", "'it''s'", "'héllo'", "'x%y'"})
		default:
			return g.column(g.pick([]string{"status", "name", "Mixed", "user"}))
		}
	}
	d--
	switch g.r.IntN(6) {
	case 0:
		return fmt.Sprintf("%s(%s)", g.pick([]string{"LOWER", "UPPER"}), g.str(d))
	case 1:
		return fmt.Sprintf("REPLACE(%s, %s, %s)", g.str(d), g.str(d), g.str(d))
	case 2:
		switch g.target {
		case "postgres":
			return g.str(d) + " || " + g.str(d)
		case "mssql":
			return g.str(d) + " + " + g.str(d)
		default:
			return fmt.Sprintf("CONCAT(%s, %s)", g.str(d), g.str(d))
		}
	case 3:
		return fmt.Sprintf("COALESCE(%s, %s)", g.str(d), g.str(d))
	case 4:
		fn := map[string]string{"postgres": "SUBSTR", "mssql": "SUBSTRING", "mysql": "SUBSTRING"}[g.target]
		return fmt.Sprintf("%s(%s, 1, 2)", fn, g.str(d))
	default:
		return fmt.Sprintf("CASE WHEN %s THEN %s ELSE %s END", g.predicate(d), g.str(d), g.str(d))
	}
}

func (g *generator) time(d int) string {
	now := map[string][]string{
		"postgres": {"now()", "CURRENT_TIMESTAMP", "LOCALTIMESTAMP(3)", "clock_timestamp()"},
		"mssql":    {"GETDATE()", "SYSDATETIME()", "CURRENT_TIMESTAMP", "GETUTCDATE()"},
		"mysql":    {"NOW()", "CURRENT_TIMESTAMP(6)", "NOW(3)", "UTC_TIMESTAMP()"},
	}[g.target]
	if d <= 0 || g.r.IntN(3) == 0 {
		if g.r.IntN(2) == 0 {
			return g.column("created_at")
		}
		return g.pick(now)
	}
	d--
	switch g.target {
	case "postgres":
		return g.time(d) + " + INTERVAL '1 day'"
	case "mssql":
		return fmt.Sprintf("DATEADD(%s, %s, %s)", g.pick([]string{"day", "hour", "month"}), g.num(d), g.time(d))
	default:
		return fmt.Sprintf("TIMESTAMPADD(%s, %s, %s)", g.pick([]string{"DAY", "HOUR", "MONTH"}), g.num(d), g.time(d))
	}
}

func (g *generator) predicate(d int) string {
	cmp := g.pick([]string{"=", "<>", "!=", "<", "<=", ">", ">="})
	if d <= 0 {
		return g.num(0) + " " + cmp + " " + g.num(0)
	}
	d--
	not := ""
	if g.r.IntN(3) == 0 {
		not = "NOT "
	}
	switch g.r.IntN(11) {
	case 0:
		return g.num(d) + " " + cmp + " " + g.num(d)
	case 1:
		return g.str(d) + " " + cmp + " " + g.str(d)
	case 2:
		return g.time(d) + " " + cmp + " " + g.time(d)
	case 3:
		return g.value(d) + " IS " + not + "NULL"
	case 4:
		return fmt.Sprintf("%s %sIN (%s, %s)", g.num(d), not, g.num(d), g.num(d))
	case 5:
		return fmt.Sprintf("%s %sBETWEEN %s AND %s", g.num(d), not, g.num(d), g.num(d))
	case 6:
		return fmt.Sprintf("%s %sLIKE 'a%%'", g.str(d), not)
	case 7:
		return g.predicate(d) + " AND " + g.predicate(d)
	case 8:
		return g.predicate(d) + " OR " + g.predicate(d)
	case 9:
		return "NOT (" + g.predicate(d) + ")"
	default:
		if g.target != "mssql" && g.r.IntN(2) == 0 {
			return g.column("flag")
		}
		return "(" + g.predicate(d) + ")"
	}
}

// typeNames are allowlisted declarations the generator draws from.
func (g *generator) typeNames() []string {
	return map[string][]string{
		"postgres": {"integer", "bigint", "numeric(18, 4)", "numeric", "text", "varchar(20)",
			"character varying(255)", "timestamp(3) with time zone", "timestamp without time zone",
			"double precision", "boolean", "uuid", "jsonb", "bytea", "time(6)", "char(1)"},
		"mssql": {"int", "bigint", "decimal(18, 4)", "nvarchar(max)", "varchar(8000)", "datetime2(7)",
			"datetimeoffset", "bit", "uniqueidentifier", "varbinary(max)", "float(53)", "time(3)", "nchar(10)"},
		"mysql": {"int", "bigint unsigned", "decimal(10, 2) unsigned", "varchar(255)", "longtext",
			"datetime(6)", "timestamp", "json", "tinyint", "double", "binary(16)", "char(36)", "year"},
	}[g.target]
}
