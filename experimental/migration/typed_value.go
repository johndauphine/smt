package migration

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const maxTypedValueBytes = 4096

var postgresTypeNames = []string{"text", "varchar", "bytea", "date", "time", "timestamp", "int2", "int4", "int8", "numeric"}

func boundKind(kind ValueKind) bool {
	switch kind {
	case Int64, Text, Bytes, Date, Time, LocalTimestamp:
		return true
	default:
		return false
	}
}

func typedLexical(kind ValueKind, text string) bool {
	if len(text) > maxTypedValueBytes {
		return false
	}
	switch kind {
	case Text:
		return utf8.ValidString(text) && !strings.ContainsRune(text, 0)
	case Bytes:
		decoded, err := hex.DecodeString(text)
		return err == nil && hex.EncodeToString(decoded) == text
	case Date, Time, LocalTimestamp:
		return temporalValue(kind, text)
	default:
		return false
	}
}

func temporalValue(kind ValueKind, value string) bool {
	var layout string
	date := kind == Date || kind == LocalTimestamp
	if date && (len(value) < 10 || value[:4] == "0000") {
		return false
	}
	switch kind {
	case Date:
		layout = "2006-01-02"
	case Time:
		layout = "15:04:05"
	case LocalTimestamp:
		layout = "2006-01-02T15:04:05"
	}
	base, fraction, hasFraction := strings.Cut(value, ".")
	if hasFraction {
		if kind == Date || len(fraction) < 1 || len(fraction) > 6 {
			return false
		}
		for i := range len(fraction) {
			if !ddlDigit(fraction[i]) {
				return false
			}
		}
	}
	parsed, err := time.Parse(layout, base)
	return err == nil && parsed.Format(layout) == base
}

type typedShape struct {
	kind              ValueKind
	length, timeScale int64
}

func columnTypedShape(engine string, col ColumnFact) (typedShape, bool) {
	// These are built-in PostgreSQL types and one explicitly attested collation.
	if engine != "postgres" {
		return typedShape{}, false
	}
	typ := strings.ToLower(strings.TrimSpace(col.NativeType))
	base, detail, mod := strings.Cut(typ, "(")
	base = strings.TrimSpace(base)
	if mod {
		modifier, suffix, ok := strings.Cut(detail, ")")
		n, err := strconv.ParseInt(modifier, 10, 64)
		if !ok || err != nil || strconv.FormatInt(n, 10) != modifier {
			return typedShape{}, false
		}
		if strings.HasPrefix(base, "time") && (col.TimeScale == nil || n != *col.TimeScale) ||
			(strings.HasPrefix(base, "varchar") || base == "character varying") && (col.Length == nil || n != *col.Length) {
			return typedShape{}, false
		}
		if suffix = strings.TrimSpace(suffix); suffix != "" {
			base += " " + suffix
		}
	}
	switch base {
	case "text", "varchar", "character varying":
		if col.Collation != "pg_catalog.C" || base == "text" && col.Length != nil {
			break
		}
		if col.Length == nil && !mod {
			return typedShape{kind: Text, length: -1}, true
		}
		if col.Length != nil && *col.Length >= 1 && *col.Length <= maxTypedValueBytes && mod {
			return typedShape{kind: Text, length: *col.Length}, true
		}
	case "bytea":
		if !mod && col.Collation == "" {
			return typedShape{kind: Bytes}, true
		}
	case "date":
		if !mod && col.Collation == "" {
			return typedShape{kind: Date}, true
		}
	case "time without time zone", "timestamp without time zone":
		if col.Collation == "" && col.TimeScale != nil && *col.TimeScale >= 0 && *col.TimeScale <= 6 {
			kind := Time
			if base == "timestamp without time zone" {
				kind = LocalTimestamp
			}
			return typedShape{kind: kind, timeScale: *col.TimeScale}, true
		}
	}
	return typedShape{}, false
}

func scratchTypeSQL(engine string, col ColumnFact) (string, error) {
	shape, ok := columnTypedShape(engine, col)
	if !ok {
		return numericTypeSQL(engine, col)
	}
	switch shape.kind {
	case Text:
		if shape.length == -1 {
			if strings.EqualFold(col.NativeType, "text") {
				return "TEXT", nil
			}
			return "VARCHAR", nil
		}
		return "VARCHAR(" + strconv.FormatInt(shape.length, 10) + ")", nil
	case Bytes:
		return "BYTEA", nil
	case Date:
		return "DATE", nil
	case Time:
		return fmt.Sprintf("TIME(%d) WITHOUT TIME ZONE", shape.timeScale), nil
	case LocalTimestamp:
		return fmt.Sprintf("TIMESTAMP(%d) WITHOUT TIME ZONE", shape.timeScale), nil
	default:
		panic("unexpected typed domain")
	}
}

func columnFact(table Table, name string) (ColumnFact, bool) {
	for _, col := range table.ColumnFacts {
		if col.Name == name {
			return col, true
		}
	}
	return ColumnFact{}, false
}

func actionValueAllowed(engine string, table Table, column string, value Value) bool {
	fact, present := columnFact(table, column)
	if value.Kind == Null {
		return true
	}
	if shape, ok := columnTypedShape(engine, fact); ok {
		return value.Kind == shape.kind || value.Kind == Reference
	}
	return (!present || numericType(fact.NativeType)) && (value.Kind == Int64 || value.Kind == Number || value.Kind == Reference)
}

func nativeValue(value Value) (any, error) {
	switch value.Kind {
	case Int64:
		return (Parameter{Value: value}).NativeInt64()
	case Text, Date, Time, LocalTimestamp:
		if typedLexical(value.Kind, value.Text) {
			return value.Text, nil
		}
	case Bytes:
		if typedLexical(Bytes, value.Text) {
			return hex.DecodeString(value.Text)
		}
	}
	return nil, fmt.Errorf("unsupported wire parameter")
}

func canonicalTyped(value Value) Value {
	if value.Kind == Time || value.Kind == LocalTimestamp {
		if base, frac, ok := strings.Cut(value.Text, "."); ok {
			frac = strings.TrimRight(frac, "0")
			value.Text = base
			if frac != "" {
				value.Text += "." + frac
			}
		}
	}
	return value
}

func temporalCast(placeholder string, kind ValueKind) string {
	var native string
	switch kind {
	case Date:
		native = "date"
	case Time:
		native = "time without time zone"
	case LocalTimestamp:
		native = "timestamp without time zone"
	default:
		return placeholder
	}
	// The first cast gives the wire parameter PostgreSQL's text type. The
	// server parses the strict ISO value and applies the actual column typmod.
	return "CAST(CAST(" + placeholder + " AS pg_catalog.text) AS " + native + ")"
}

func typedPairAllowed(c Catalog, target string) bool {
	return c.Engine == target || !hasTypedColumns(c)
}

func hasTypedColumns(c Catalog) bool {
	for _, table := range c.Tables {
		for _, col := range table.ColumnFacts {
			if _, ok := columnTypedShape(c.Engine, col); ok {
				return true
			}
		}
	}
	return false
}

func referenceTypeAllowed(c Catalog, table Table, column string, value Value) bool {
	if value.Kind != Reference || c.Version == 0 {
		return true
	}
	from, _ := c.table(value.From)
	source, _ := columnFact(from, value.Column)
	destination, _ := columnFact(table, column)
	origin, typedSource := columnTypedShape(c.Engine, source)
	target, typedTarget := columnTypedShape(c.Engine, destination)
	if typedSource || typedTarget {
		return typedSource && typedTarget && origin.kind == target.kind
	}
	shape, err := numericColumnShape(c.Engine, source)
	return err == nil && shape.bits > 0 && (!shape.unsigned || shape.bits < 64)
}
