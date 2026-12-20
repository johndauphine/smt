package migration

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// structuredShape identifies native domains sharing a text, byte, time
// or numeric binding. Only recognized declarations enter the renderer.
func structuredShape(engine string, col ColumnFact) (typedShape, bool) {
	if col.Unsigned {
		return typedShape{}, false
	}
	typ := strings.ToLower(strings.TrimSpace(col.NativeType))
	switch engine {
	case "postgres":
		return postgresNativeShape(typ, col)
	case "mysql":
		return mysqlNativeShape(typ, col)
	case "mssql":
		return sqlServerNativeShape(typ, col)
	}
	return typedShape{}, false
}

func fixedShape(col ColumnFact) (typedShape, bool) {
	if col.Length == nil || *col.Length < 1 || *col.Length > 255 {
		return typedShape{}, false
	}
	return typedShape{kind: Text, length: *col.Length, special: "char"}, true
}

func nativeFloat(typ string, col ColumnFact, precision int64) (typedShape, bool) {
	if col.Precision == nil || *col.Precision != precision || col.Scale != nil && *col.Scale != 0 {
		return typedShape{}, false
	}
	return typedShape{kind: Number, special: typ}, true
}

func postgresNativeShape(typ string, col ColumnFact) (typedShape, bool) {
	if neutralCollationAllowed("postgres", col.Collation) || col.Collation == "pg_catalog.C" {
		if typ == "text[]" {
			return typedShape{kind: Text, special: "text[]"}, true
		}
		if col.Length != nil && typ == fmt.Sprintf("character(%d)", *col.Length) {
			return fixedShape(col)
		}
	}
	if col.Collation == "" {
		switch typ {
		case "uuid", "jsonb", "bigint[]":
			return typedShape{kind: Text, special: typ}, true
		case "real":
			return nativeFloat(typ, col, 24)
		case "double precision":
			return nativeFloat(typ, col, 53)
		}
	}
	return typedShape{}, false
}

func mysqlNativeShape(typ string, col ColumnFact) (typedShape, bool) {
	if strings.HasPrefix(typ, "enum(") || strings.HasPrefix(typ, "set(") {
		return mysqlMembers(col)
	}
	if col.Collation != "" {
		if col.Length != nil && typ == fmt.Sprintf("char(%d)", *col.Length) && neutralCollationAllowed("mysql", col.Collation) {
			shape, ok := fixedShape(col)
			if shape.length == 36 && col.HasDefault && strings.EqualFold(strings.TrimSpace(col.Default), "uuid()") {
				shape.special = "uuid_char"
			}
			return shape, ok
		}
		return typedShape{}, false
	}
	switch typ {
	case "float":
		return nativeFloat(typ, col, 12)
	case "double":
		return nativeFloat(typ, col, 22)
	case "json":
		return typedShape{kind: Text, special: "json"}, true
	case "blob", "mediumblob", "tinyblob":
		return typedShape{kind: Bytes, special: typ}, true
	}
	if col.TimeScale != nil && *col.TimeScale >= 0 && *col.TimeScale <= 6 &&
		(typ == fmt.Sprintf("timestamp(%d)", *col.TimeScale) || typ == "timestamp" && *col.TimeScale == 0) {
		return typedShape{kind: LocalTimestamp, special: "timestamp", timeScale: *col.TimeScale}, true
	}
	if col.Length != nil && *col.Length >= 1 && *col.Length <= 8000 {
		n := *col.Length
		switch typ {
		case fmt.Sprintf("binary(%d)", n):
			if n <= 255 {
				return typedShape{kind: Bytes, special: "binary", length: n}, true
			}
		case fmt.Sprintf("varbinary(%d)", n):
			return typedShape{kind: Bytes, special: "varbinary", length: n}, true
		}
	}
	return typedShape{}, false
}

func (s typedShape) specialName(engine string) string {
	if s.special == "uuid" && engine == "mssql" {
		return "uniqueidentifier"
	}
	if s.special == "uuid_char" {
		return "char"
	}
	return s.special
}

func (s typedShape) declaration(engine string) string {
	name := strings.ToUpper(s.specialName(engine))
	switch s.special {
	case "enum", "set":
		return name + "('" + strings.ReplaceAll(s.members, ",", "','") + "')"
	case "binary", "varbinary", "char", "uuid_char":
		return fmt.Sprintf("%s(%d)", name, s.length)
	case "timestamp":
		return fmt.Sprintf("TIMESTAMP(%d)", s.timeScale)
	}
	return name
}

var uuidText = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// Only one-dimensional, canonical arrays. No quoted elements, implicit
// NULLs, escaped delimiters, dimensions, or locale-sensitive input.
func arrayValue(kind, text string) bool {
	if text == "{}" {
		return true
	}
	if len(text) < 3 || text[0] != '{' || text[len(text)-1] != '}' {
		return false
	}
	for _, item := range strings.Split(text[1:len(text)-1], ",") {
		if kind == "text[]" {
			if item == "" || item == "null" || !neutralText(item, -1) {
				return false
			}
		} else {
			n, err := strconv.ParseInt(item, 10, 64)
			if err != nil || strconv.FormatInt(n, 10) != item {
				return false
			}
		}
	}
	return true
}

func (s typedShape) accepts(text string) bool {
	if s.check != "" {
		return s.acceptsCheckedText(text)
	}
	switch s.special {
	case "enum", "set":
		return s.validMember(text)
	case "char":
		return fixedCode(text, s.length)
	case "uuid", "uuid_char":
		return uuidText.MatchString(text)
	case "json", "jsonb":
		return json.Valid([]byte(text)) && validJSONUnicode(text)
	case "text[]", "bigint[]":
		return arrayValue(s.special, text)
	case "binary":
		return int64(len(text)) == 2*s.length
	case "varbinary":
		return int64(len(text)) <= 2*s.length
	case "tinyblob":
		return len(text) <= 510
	}
	if s.timeScale < 7 && (s.kind == Time || s.kind == LocalTimestamp || s.kind == OffsetTimestamp) {
		if _, tail, ok := strings.Cut(text, "."); ok {
			if end := strings.IndexAny(tail, "Z+-"); end >= 0 {
				tail = tail[:end]
			}
			if len(tail) > 6 {
				return false
			}
		}
	}
	if s.joined {
		a, b, ok := strings.Cut(text, " ")
		return ok && (s.length < 0 || int64(len(text)) <= s.length) && neutralText(a, -1) && neutralText(b, -1)
	}
	return !s.neutral || neutralText(text, s.length)
}

func (s typedShape) postgresBind(placeholder string) string {
	switch s.special {
	case "uuid", "jsonb", "text[]", "bigint[]":
		return "CAST(CAST(" + placeholder + " AS pg_catalog.text) AS " + s.special + ")"
	}
	return temporalCast(placeholder, s.kind)
}

// currentTimestamp returns the MySQL clock spelling for an attested
// TIMESTAMP declaration, with its exact fractional precision.
func (s typedShape) currentTimestamp() string {
	if s.timeScale == 0 {
		return "CURRENT_TIMESTAMP"
	}
	return fmt.Sprintf("CURRENT_TIMESTAMP(%d)", s.timeScale)
}

// A fixed-width code uses exactly its declared width, so snapshots never
// have to guess whether trailing spaces were padding. One case only avoids
// false equality under case-insensitive collations.
func fixedCode(value string, width int64) bool {
	if int64(len(value)) != width {
		return false
	}
	for i := range len(value) {
		if !(value[i] >= 'A' && value[i] <= 'Z' || ddlDigit(value[i])) {
			return false
		}
	}
	return true
}

// mysqlMembers accepts only unambiguous identifiers as labels. Their
// original order matters to both ENUM and SET storage. The grammar needs
// no SQL escapes or server-specific interpretation of string literals.
var memberName = regexp.MustCompile("^[a-z][a-z0-9_]{0,62}$")

func mysqlMembers(col ColumnFact) (typedShape, bool) {
	raw := strings.TrimSpace(col.NativeType)
	base, body, ok := strings.Cut(raw, "('")
	if !ok || base != "enum" && base != "set" || !strings.HasSuffix(body, "')") || len(raw) > 4096 || col.Length == nil || !neutralCollationAllowed("mysql", col.Collation) {
		return typedShape{}, false
	}
	values := strings.Split(strings.TrimSuffix(body, "')"), "','")
	if len(values) > 64 {
		return typedShape{}, false
	}
	width := 0
	for i, v := range values {
		if !memberName.MatchString(v) || slices.Contains(values[:i], v) {
			return typedShape{}, false
		}
		width = max(width, len(v))
	}
	labels := strings.Join(values, ",")
	if base == "set" {
		width = len(labels)
	}
	if int64(width) != *col.Length {
		return typedShape{}, false
	}
	return typedShape{kind: Text, special: base, members: labels, length: int64(width)}, true
}

func (s typedShape) validMember(text string) bool {
	values := strings.Split(s.members, ",")
	if s.special == "enum" {
		return slices.Contains(values, text)
	}
	if text == "" {
		return true
	}
	for _, part := range strings.Split(text, ",") {
		i := slices.Index(values, part)
		if i < 0 {
			return false
		}
		values = values[i+1:]
	}
	return true
}

// Preserve exact money projections. Approximate values must be finite and
// round-trip through decimal text without applying any tolerance.
func observedNativeNumber(raw any) (Value, bool) {
	var v float64
	switch x := raw.(type) {
	case float32:
		v = float64(x)
	case float64:
		v = x
	case string:
		return Value{Kind: Number, Text: canonicalNumber(x)}, validNumber(x)
	case []byte:
		if text := string(x); validNumber(text) {
			return Value{Kind: Number, Text: canonicalNumber(text)}, true
		}
		parsed, err := strconv.ParseFloat(string(x), 64)
		if err != nil {
			return Value{}, false
		}
		v = parsed
	default:
		return Value{}, false
	}
	text := strconv.FormatFloat(v, 'f', -1, 64)
	return Value{Kind: Number, Text: text}, validNumber(text)
}
