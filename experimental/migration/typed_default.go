package migration

import (
	"strings"

	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/expr"
)

// typedDefaultClass is a typed column's default inside the expression IR
// used for source reconstruction and structural comparison. It covers
//
//   - a literal in the column's typed domain: neutral-alphabet text, an ISO
//     date, a time, a local timestamp within the column's fractional
//     precision, or a boolean (true, false, or 1 and 0 on SQL Server and
//     MySQL). Its value is compared exactly.
//   - a clock: the current local or UTC timestamp on a local timestamp
//     column, the current date on a date column and the current time on a
//     time column. Its value differs between runs and engines, so scratch
//     snapshots compare only its presence (see clockMask) unless a
//     connected write provides deterministic clock values (connectedClocks).
//   - native UUID generators, fixed codes, ordered enum or set labels
//     and empty PostgreSQL JSON objects and arrays. Generated UUIDs must
//     be overridden with concrete test values on every insert.
//
// Any other default on a typed column, including NULL spelled out, the
// UTC date or time, and every expression outside the IR, stays a catalog
// gap.
type typedDefaultClass struct {
	// label is the engine-neutral comparison form, such as "text:pending",
	// "local_timestamp:2000-01-01T00:00:00" or "clock:now".
	label string
	// node is the normalized expression, rendered in a dialect by
	// typedDefaultSQL.
	node  expr.Node
	clock bool
}

// typedDefault classifies raw, a typed column's default as its catalog
// reports it in engine's dialect.
func typedDefault(engine string, shape typedShape, raw string) (typedDefaultClass, bool) {
	if shape.special != "" {
		spelling := strings.ToLower(strings.TrimSpace(raw))
		switch shape.special {
		case "enum", "set":
			if len(raw) >= 2 && raw[0] == '\'' && raw[len(raw)-1] == '\'' && shape.validMember(raw[1:len(raw)-1]) {
				value := raw[1 : len(raw)-1]
				return typedDefaultClass{label: shape.special + ":" + value, node: expr.Lit{Kind: expr.LitString, Str: value}}, true
			}
		case "char":
			n, ok := unwrapParen(expr.ParseDefault(raw, driver.Canonicalize(engine))).(expr.Lit)
			if ok && n.Kind == expr.LitString && !n.Bare && fixedCode(n.Str, shape.length) {
				quoted := "'" + n.Str + "'"
				if raw == quoted || engine == "postgres" && raw == quoted+"::bpchar" || engine == "mssql" && raw == "("+quoted+")" {
					return typedDefaultClass{label: "char:" + n.Str, node: n}, true
				}
			}
		case "uuid_char":
			if engine == "mysql" && spelling == "uuid()" {
				return typedDefaultClass{label: "uuid:mysql", node: expr.Call{Fn: expr.UuidGen}}, true
			}
		case "uuid":
			if engine == "postgres" && spelling == "gen_random_uuid()" || engine == "mssql" && (spelling == "(newid())" || spelling == "newid()") {
				return typedDefaultClass{label: "uuid:random", node: expr.Call{Fn: expr.UuidGen}}, true
			}
		case "jsonb", "text[]", "bigint[]":
			if engine == "postgres" && (spelling == "'{}'::"+shape.special || spelling == "'{}'") {
				return typedDefaultClass{label: shape.special + ":{}", node: expr.Lit{Kind: expr.LitString, Str: "{}"}}, true
			}
		case "timestamp":
			if strings.EqualFold(spelling, shape.currentTimestamp()) {
				return clockDefault(LocalTimestamp, expr.Call{Fn: expr.NowDateTime})
			}
		}
		return typedDefaultClass{}, false
	}
	n := expr.ParseDefault(raw, driver.Canonicalize(engine))
	if n == nil || !expr.Closed(n) {
		return typedDefaultClass{}, false
	}
	n = unwrapDefault(n, shape.kind)
	switch v := n.(type) {
	case expr.Lit:
		if shape.kind == Boolean {
			return booleanDefault(v)
		}
		if v.Kind != expr.LitString || v.Bare {
			return typedDefaultClass{}, false
		}
		return typedLiteralDefault(shape, v.Str)
	case expr.Call:
		if shape.kind == OffsetTimestamp && v.Fn == expr.NowDateTime && nativeInstantClock(engine, raw) {
			return typedDefaultClass{label: "clock:instant", node: v, clock: true}, true
		}
		return clockDefault(shape.kind, v)
	case expr.Cast:
		// A local clock cast to the column's own date or time class. A UTC
		// clock cast to date or time stays a gap: its label would read
		// like the local one, and engines spell it differently (MySQL
		// UTC_DATE()), so the comparison could not verify the UTC part.
		call, ok := unwrapParen(v.X).(expr.Call)
		if !ok || call.Fn != expr.NowDateTime ||
			v.To == expr.CastDate && shape.kind != Date || v.To == expr.CastTime && shape.kind != Time {
			return typedDefaultClass{}, false
		}
		fn := expr.CurrentDate
		if v.To == expr.CastTime {
			fn = expr.CurrentTime
		}
		return clockDefault(shape.kind, expr.Call{Fn: fn, Keyword: true})
	}
	return typedDefaultClass{}, false
}

// unwrapDefault strips grouping and a literal's cast to the column's own
// date or time class, as PostgreSQL reports '2024-01-01'::date.
func unwrapDefault(n expr.Node, kind ValueKind) expr.Node {
	n = unwrapParen(n)
	if c, ok := n.(expr.Cast); ok {
		if _, lit := unwrapParen(c.X).(expr.Lit); lit && (c.To == expr.CastDate && kind == Date || c.To == expr.CastTime && kind == Time) {
			return unwrapParen(c.X)
		}
	}
	return n
}

func unwrapParen(n expr.Node) expr.Node {
	for {
		p, ok := n.(expr.Paren)
		if !ok {
			return n
		}
		n = p.X
	}
}

// typedLiteralDefault admits a string literal that is a valid value of the
// column's typed domain.
func typedLiteralDefault(shape typedShape, text string) (typedDefaultClass, bool) {
	switch shape.kind {
	case Text:
		// Every text literal default stays in the neutral alphabet, so it
		// needs no escaping and compares alike under every collation.
		if !neutralText(text, shape.length) {
			return typedDefaultClass{}, false
		}
	case Date:
	case Time, LocalTimestamp:
		if shape.kind == LocalTimestamp && len(text) > 10 && text[10] == ' ' {
			text = text[:10] + "T" + text[11:]
		}
		if _, fraction, ok := strings.Cut(text, "."); ok && int64(len(fraction)) > shape.timeScale {
			return typedDefaultClass{}, false
		}
	default:
		return typedDefaultClass{}, false
	}
	if !typedLexical(shape.kind, text) {
		return typedDefaultClass{}, false
	}
	value := canonicalTyped(Value{Kind: shape.kind, Text: text})
	literal := value.Text
	if shape.kind == LocalTimestamp {
		// Every engine accepts a space between date and time in a literal.
		literal = literal[:10] + " " + literal[11:]
	}
	return typedDefaultClass{label: string(shape.kind) + ":" + value.Text, node: expr.Lit{Kind: expr.LitString, Str: literal}}, true
}

// booleanDefault admits a boolean literal, or 0 or 1 as SQL Server and
// MySQL spell one.
func booleanDefault(v expr.Lit) (typedDefaultClass, bool) {
	var value bool
	switch {
	case v.Kind == expr.LitBool:
		value = v.Bool
	case v.Kind == expr.LitNumber && (v.Num == "0" || v.Num == "1"):
		value = v.Num == "1"
	default:
		return typedDefaultClass{}, false
	}
	label := "boolean:false"
	if value {
		label = "boolean:true"
	}
	return typedDefaultClass{label: label, node: expr.Lit{Kind: expr.LitBool, Bool: value}}, true
}

// clockDefault admits a clock call that matches the column's class.
func clockDefault(kind ValueKind, call expr.Call) (typedDefaultClass, bool) {
	var label string
	switch {
	case kind == LocalTimestamp && call.Fn == expr.NowDateTime:
		label = "clock:now"
	case kind == LocalTimestamp && call.Fn == expr.UtcNow:
		label = "clock:utc"
	case kind == Date && call.Fn == expr.CurrentDate:
		label = "clock:date"
	case kind == Time && call.Fn == expr.CurrentTime:
		label = "clock:time"
	default:
		return typedDefaultClass{}, false
	}
	return typedDefaultClass{label: label, node: expr.Call{Fn: call.Fn, Raw: call.Raw, Keyword: true}, clock: true}, true
}

// typedDefaultSQL renders an admitted typed default in engine's dialect,
// through the same expression renderer the deterministic DDL uses.
func typedDefaultSQL(engine string, shape typedShape, class typedDefaultClass) (string, error) {
	info := expr.ColInfo{Textual: shape.kind == Text, Boolean: shape.kind == Boolean, TZAware: shape.kind == OffsetTimestamp}
	if shape.kind == LocalTimestamp || shape.kind == Time {
		scale := int(shape.timeScale)
		info.DatetimePrecision = &scale
	}
	sql, err := expr.Render(class.node, expr.Opts{Target: driver.Canonicalize(engine), Kind: "default", Col: info})
	if err != nil {
		return "", err
	}
	// MySQL accepts CURRENT_TIMESTAMP bare; any other function default
	// must be a parenthesized expression.
	if call, ok := class.node.(expr.Call); ok && engine == "mysql" && call.Fn != expr.NowDateTime {
		sql = "(" + sql + ")"
	}
	return sql, nil
}

// clockMask is the constant a scratch snapshot reads in place of a clock
// default column's value, so that runs and engines compare alike. NULL
// stays NULL, so presence is still compared.
func clockMask(kind ValueKind) string {
	switch kind {
	case Date:
		return "'2000-01-01'"
	case Time:
		return "'00:00:00'"
	}
	return "'2000-01-01 00:00:00'"
}

// typedDefaultGaps lists the typed defaults of a versioned catalog as
// findings for whole-script runs, whose candidate grammar has no typed
// DEFAULT clause.
func typedDefaultGaps(c Catalog) []CatalogGap {
	var out []CatalogGap
	if c.Version != CatalogVersion {
		return nil
	}
	for _, table := range c.Tables {
		for _, col := range table.ColumnFacts {
			shape, typed := columnTypedShape(c.Engine, col)
			if typed && col.HasDefault {
				out = append(out, CatalogGap{table.Name, col.Name, "typed_default_requires_hybrid"})
			} else if columnCheck(c.Engine, table, col.Name) != "" || col.Computed != "" || c.Engine == "mysql" && col.Identity != nil ||
				shape.special != "" || shape.length > maxNeutralLength || shape.timeScale > 6 || shape.kind == Time && c.Engine != "postgres" {
				out = append(out, CatalogGap{table.Name, col.Name, "column_requires_hybrid"})
			}
		}
	}
	return out
}

// columnClockDefault reports whether a column's default reads the clock.
func columnClockDefault(engine string, col ColumnFact) bool {
	shape, typed := columnTypedShape(engine, col)
	if !typed || !col.HasDefault {
		return false
	}
	class, ok := typedDefault(engine, shape, col.Default)
	return ok && class.clock
}

// nativeInstantClock checks the actual native spelling before the general
// expression parser can discard casts or an explicit precision.
func nativeInstantClock(engine, raw string) bool {
	name := strings.ToLower(strings.TrimSpace(raw))
	switch engine {
	case "postgres":
		return name == "now()" || name == "current_timestamp"
	case "mssql":
		return name == "sysdatetimeoffset()" || name == "(sysdatetimeoffset())"
	}
	return false
}
