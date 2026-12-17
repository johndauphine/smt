//go:build smt_scratch_integration

package migration

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

func crmBase(col ColumnFact) string {
	s := strings.ToLower(col.NativeType)
	if i := strings.IndexAny(s, "( "); i >= 0 {
		s = s[:i]
	}
	return s
}
func crmBinary(col ColumnFact) bool {
	return slices.Contains([]string{"bytea", "image", "binary", "varbinary", "tinyblob", "blob", "longblob", "mediumblob"}, crmBase(col))
}
func crmTemporal(col ColumnFact) bool {
	return slices.Contains([]string{"time", "date", "timestamp", "datetime", "datetime2", "datetimeoffset", "smalldatetime"}, crmBase(col))
}

// The CRM author transmits arrays as JSON and MySQL SETs as comma-separated
// members. Convert only their wire representation, never their logical values.
func crmTextParam(engine string, col ColumnFact, s string) (string, error) {
	if col.Name == "skills" && !strings.HasPrefix(strings.TrimSpace(s), "[") && crmBase(col) != "set" {
		items := strings.Split(s, ",")
		if s == "" {
			items = []string{}
		}
		encoded, err := json.Marshal(items)
		if err != nil {
			return "", err
		}
		s = string(encoded)
	}
	if engine == "postgres" && strings.HasSuffix(col.NativeType, "[]") {
		var items []json.RawMessage
		if json.Unmarshal([]byte(s), &items) != nil || items == nil {
			return "", fmt.Errorf("expected JSON array")
		}
		var values []string
		for _, raw := range items {
			if col.NativeType == "bigint[]" {
				if _, err := strconv.ParseInt(string(raw), 10, 64); err != nil {
					return "", err
				}
				values = append(values, string(raw))
			} else {
				var item string
				if !decodeBoundText(raw, &item) {
					return "", fmt.Errorf("invalid string array")
				}
				values = append(values, `"`+strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(item)+`"`)
			}
		}
		return "{" + strings.Join(values, ",") + "}", nil
	}
	return s, nil
}

func crmPGParameter(ph string, c ColumnFact) string {
	// Force the wire format to text for pgx. Never interpolate catalog SQL.
	ty := ""
	switch crmBase(c) {
	case "timestamp", "time":
		ty = crmBase(c) + " without time zone"
		if strings.HasSuffix(c.NativeType, " with time zone") {
			ty = crmBase(c) + " with time zone"
		}
	case "date", "json", "jsonb", "uuid", "text[]", "bigint[]":
		ty = crmBase(c)
	}
	if ty == "" {
		return ph
	}
	return "CAST(CAST(" + ph + " AS pg_catalog.text) AS " + ty + ")"
}

// Compile one action against a read-back table. The fixture contract already
// requires one row per table, full primary-key selectors and no model SQL.
func crmWrite(s *nativeScratchSession, table Table, a Action) (string, []any, error) {
	engine := s.slot.trust.Resource.Engine
	d := dialectFor(engine)
	var args []any
	var fields, values, assignments, where []string
	for _, group := range []struct {
		predicate bool
		fields    map[string]Value
	}{{false, a.Values}, {true, a.Where}} {
		for _, col := range sortedKeys(group.fields) {
			v := group.fields[col]
			fact, ok := columnFact(table, col)
			if !ok || fact.Computed != "" || !group.predicate && fact.Identity != nil {
				return "", nil, fmt.Errorf("invalid write column %s", col)
			}
			q := d.QuoteIdentifier(col)
			var expr string
			switch {
			case v.Kind == Null:
				expr = "NULL"
			case v.Kind == Number && validNumber(v.Text):
				expr = v.Text
				if crmBase(fact) == "boolean" {
					switch expr {
					case "1":
						expr = "TRUE"
					case "0":
						expr = "FALSE"
					default:
						return "", nil, fmt.Errorf("not a boolean")
					}
				}
			case crmBound(v):
				var arg any = v.Text
				var err error
				if v.Kind == Bytes {
					arg, err = hex.DecodeString(v.Text)
				}
				if v.Kind == Text {
					arg, err = crmTextParam(engine, fact, v.Text)
				}
				if err != nil {
					return "", nil, err
				}
				args = append(args, arg)
				expr = d.ParameterPlaceholder(len(args))
				if engine == "postgres" {
					expr = crmPGParameter(expr, fact)
				}
			default:
				return "", nil, fmt.Errorf("invalid bound value")
			}
			if group.predicate {
				where = append(where, q+" = "+expr)
			} else {
				fields = append(fields, q)
				values = append(values, expr)
				assignments = append(assignments, q+" = "+expr)
			}
		}
	}
	tbl := d.QualifyTable(s.slot.trust.Namespace, table.Name)
	switch a.Op {
	case Insert:
		return "INSERT INTO " + tbl + " (" + strings.Join(fields, ", ") + ") VALUES (" + strings.Join(values, ", ") + ")", args, nil
	case Update, Delete:
		if len(where) == 0 {
			return "", nil, fmt.Errorf("missing selector")
		}
		pred := " WHERE " + strings.Join(where, " AND ")
		if a.Op == Delete {
			return "DELETE FROM " + tbl + pred, args, nil
		}
		return "UPDATE " + tbl + " SET " + strings.Join(assignments, ", ") + pred, args, nil
	default:
		return "", nil, fmt.Errorf("unknown operation")
	}
}

func crmProjection(engine string, c ColumnFact) string {
	x := dialectFor(engine).QuoteIdentifier(c.Name)
	if engine == "postgres" && strings.HasSuffix(c.NativeType, "[]") {
		return "pg_catalog.array_to_json(" + x + ")::pg_catalog.text"
	}
	if engine == "mssql" {
		switch crmBase(c) {
		case "money", "smallmoney":
			return "CAST(" + x + " AS DECIMAL(19,4))"
		case "uniqueidentifier":
			return "CONVERT(varchar(36)," + x + ")"
		}
	}
	if crmTemporal(c) {
		switch engine {
		case "mssql":
			return "CONVERT(varchar(48)," + x + ",126)"
		case "postgres":
			return "CAST(" + x + " AS pg_catalog.text)"
		case "mysql":
			return "CAST(" + x + " AS CHAR)"
		}
	}
	return x
}

// Keep NULL distinct from empty text and empty binary. Booleans and their
// bit / tinyint equivalents use 0/1. Numeric values never pass through float64
// unless the source is itself floating point.
func crmObserved(col ColumnFact, raw any) (any, error) {
	if raw == nil {
		return nil, nil
	}
	if crmBinary(col) {
		b, ok := raw.([]byte)
		if !ok {
			return nil, fmt.Errorf("unexpected binary wire type %T", raw)
		}
		return hex.EncodeToString(b), nil
	}
	var text string
	switch x := raw.(type) {
	case []byte:
		text = string(x)
	case string:
		text = x
	case bool:
		if x {
			text = "1"
		} else {
			text = "0"
		}
	case int64:
		text = strconv.FormatInt(x, 10)
	case uint64:
		text = strconv.FormatUint(x, 10)
	case float32:
		// pgx promotes REAL to float64. Widen the exact value here too
		// before choosing the shortest decimal spelling on either wire.
		text = strconv.FormatFloat(float64(x), 'g', -1, 64)
	case float64:
		text = strconv.FormatFloat(x, 'g', -1, 64)
	default:
		return nil, fmt.Errorf("unexpected wire type %T", raw)
	}
	if !utf8.ValidString(text) {
		return nil, fmt.Errorf("invalid observation encoding")
	}
	if crmTemporal(col) {
		if len(text) > 10 && text[10] == ' ' {
			text = text[:10] + "T" + text[11:]
		}
		if strings.Contains(text, "T") {
			for _, suffix := range []string{"Z", "+00:00", "+00"} {
				if strings.HasSuffix(text, suffix) {
					text = strings.TrimSuffix(text, suffix)
					break
				}
			}
		}
		kind := Time
		if crmBase(col) == "date" {
			kind = Date
		} else if strings.Contains(text, "T") {
			kind = LocalTimestamp
		}
		if !crmBound(Value{Kind: kind, Text: text}) {
			return nil, fmt.Errorf("invalid or non-UTC temporal observation")
		}
		if strings.Contains(text, ".") {
			text = strings.TrimSuffix(strings.TrimRight(text, "0"), ".")
		}
		return text, nil
	}
	switch col.Name {
	case "employee_uuid", "external_id":
		return strings.ToLower(text), nil
	case "settings", "skills", "tags", "big_ids", "metadata", "attributes", "profile":
		if crmBase(col) == "set" {
			if text == "" {
				return "[]", nil
			}
			js, _ := json.Marshal(strings.Split(text, ","))
			return string(js), nil
		}
		decoder := json.NewDecoder(strings.NewReader(text))
		decoder.UseNumber()
		var doc any
		if !json.Valid([]byte(text)) || checkJSONValue(decoder, 0) != nil {
			return nil, fmt.Errorf("invalid JSON observation")
		}
		decoder = json.NewDecoder(strings.NewReader(text))
		decoder.UseNumber()
		if decoder.Decode(&doc) != nil {
			return nil, fmt.Errorf("invalid JSON observation")
		}
		b, err := json.Marshal(doc)
		return string(b), err
	}
	switch crmBase(col) {
	case "numeric", "decimal", "money", "smallmoney", "integer", "int", "smallint", "bigint", "tinyint", "bit", "boolean", "double", "float", "real":
		if validNumber(text) {
			text = canonicalNumber(text)
		}
	}
	return text, nil
}

func TestFullCRMValues(t *testing.T) {
	single := float32(1.1)
	mysql, err := crmObserved(ColumnFact{NativeType: "float"}, single)
	promoted, other := crmObserved(ColumnFact{NativeType: "real"}, float64(single))
	adjacent, neighbor := crmObserved(ColumnFact{NativeType: "real"}, math.Nextafter32(single, 2))
	if err != nil || other != nil || neighbor != nil || mysql != promoted || mysql == adjacent {
		t.Errorf("REAL wire precision mismatch: %v, %v, %v", mysql, promoted, adjacent)
	}
	for _, v := range []struct {
		kind, name string
		raw, want  any
	}{
		{"datetimeoffset", "start", "2026-12-17T02:03:04.1234567+00:00", "2026-12-17T02:03:04.1234567"},
		{"timestamp(6) with time zone", "start", "2026-12-17 02:03:04.120000+00", "2026-12-17T02:03:04.12"},
		{"varbinary", "b", []byte{0, 0xff}, "00ff"},
		{"bytea", "b", []byte{}, ""},
		{"bytea", "b", nil, nil},
		{"numeric", "amount", []byte("1234567890123456789012345678.1234567800"), "1234567890123456789012345678.12345678"},
		{"json", "settings", `{"z":12345678901234567890,"a":true}`, `{"a":true,"z":12345678901234567890}`},
		{"set", "skills", "sales,hr", `["sales","hr"]`},
	} {
		got, err := crmObserved(ColumnFact{Name: v.name, NativeType: v.kind}, v.raw)
		if err != nil || got != v.want {
			t.Errorf("%s got %v, %v", v.kind, got, err)
		}
	}
	if _, err := crmObserved(ColumnFact{Name: "settings", NativeType: "json"}, `{"a":1,"a":2}`); err == nil {
		t.Error("duplicate JSON key")
	}
	if _, err := crmObserved(ColumnFact{NativeType: "datetimeoffset"}, "2026-12-17T02:03:04.123+01:00"); err == nil {
		t.Error("non-UTC temporal evidence")
	}
	if _, err := crmTextParam("postgres", ColumnFact{NativeType: "bigint[]"}, `[1,"2"]`); err == nil {
		t.Error("non-integer bigint array")
	}
}

type crmState map[string]map[string]any

func crmSnapshot(ctx context.Context, s *nativeScratchSession, c crmCapture) (crmState, error) {
	d := dialectFor(c.Engine)
	state := crmState{}
	for _, table := range c.Tables {
		var projections []string
		for _, col := range table.ColumnFacts {
			projections = append(projections, crmProjection(c.Engine, col))
		}
		q := strings.Join(projections, ", ") + " FROM " + d.QualifyTable(s.slot.trust.Namespace, table.Name)
		if c.Engine == "mssql" {
			q = "SELECT TOP (2) " + q
		} else {
			q = "SELECT " + q + " LIMIT 2"
		}
		rows, err := s.writer.QueryContext(ctx, q)
		if err != nil {
			return nil, fmt.Errorf("select %s: %s", table.Name, crmDBError(err))
		}
		name := strings.ToLower(table.Name)
		if rows.Next() {
			raw := make([]any, len(projections))
			dest := make([]any, len(projections))
			for i := range raw {
				dest[i] = &raw[i]
			}
			if err := rows.Scan(dest...); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan %s", name)
			}
			row := map[string]any{}
			for i, col := range table.ColumnFacts {
				value, err := crmObserved(col, raw[i])
				if err != nil {
					rows.Close()
					return nil, fmt.Errorf("%s.%s: %w", name, col.Name, err)
				}
				row[col.Name] = value
			}
			state[name] = row
			if rows.Next() {
				rows.Close()
				return nil, fmt.Errorf("more than one row in %s", name)
			}
		}
		if rows.Close() != nil || rows.Err() != nil {
			return nil, fmt.Errorf("incomplete snapshot")
		}
	}
	return state, nil
}
