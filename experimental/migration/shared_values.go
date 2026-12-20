package migration

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Reject proposals outside the declared common domain before freezing. Never
// round, substitute or remove a proposed value to get a successful verdict.
func reviewSharedCases(cases []Case, c Catalog, target EngineProfile) TestFeedback {
	if !target.sharedProjection() {
		return TestFeedback{}
	}
	for i, test := range cases {
		for j, step := range test.Steps {
			t, _ := c.table(step.Table)
			for _, f := range t.ColumnFacts {
				v, assigned := step.Values[f.Name]
				predicate, selected := step.Where[f.Name]
				s, _ := columnTypedShape(c.Engine, f)
				if !assigned && step.Op == Insert && f.HasDefault {
					// The database supplies an omitted temporal literal. Apply
					// the same bounds as for a value written by the test author.
					if d, ok := typedDefault(c.Engine, s, f.Default); ok && !d.clock &&
						(s.kind == Date || s.kind == Time || s.kind == LocalTimestamp) {
						v = Value{Kind: s.kind, Text: strings.TrimPrefix(d.label, string(s.kind)+":")}
						assigned = true
					}
				}
				// Generated identities can select their own row. Only an
				// assignment would override the generator.
				badValue := assigned && (f.Identity != nil || !sharedInputFits(c, s, v, target.Engine))
				badKey := selected && !sharedInputFits(c, s, predicate, target.Engine)
				if target.SharedInserts && step.Op != Insert || badValue || badKey {
					issue := "outside_shared_insert_domain"
					if target.SharedWrites {
						issue = "outside_shared_write_domain"
					}
					return TestFeedback{Issue: issue, Table: t.Name, Column: f.Name, Operation: step.Op, CasePosition: i + 1, Step: j + 1}
				}
			}
		}
	}
	return TestFeedback{}
}

// A reference bypasses the literal precision check. Both databases could
// round the same value, so require a lossless binding before compilation.
func sharedInputFits(c Catalog, s typedShape, v Value, engine string) bool {
	if v.Kind == Reference && (s.kind == LocalTimestamp || s.kind == OffsetTimestamp || s.kind == Time) {
		t, _ := c.table(v.From)
		col, _ := columnFact(t, v.Column)
		origin, ok := columnTypedShape(c.Engine, col)
		if !ok || origin.kind != s.kind || origin.timeScale > s.timeScale {
			return false
		}
	}
	return sharedValueFits(s, v, engine)
}

func sharedValueFits(s typedShape, v Value, engine string) bool {
	switch v.Kind {
	case Null:
		return true
	case Reference:
		// These require an adaptation of the concrete value before binding.
		return engine != "mysql" || s.kind != OffsetTimestamp && s.special != "text[]" && s.special != "bigint[]"
	case OffsetTimestamp, LocalTimestamp, Date, Time:
		raw := v.Text
		if v.Kind == OffsetTimestamp {
			t, ok := offsetInstant(raw)
			if !ok {
				return false
			}
			raw = t.Format("2006-01-02T15:04:05.999999999")
		}
		if v.Kind != Time && (len(raw) < 10 || raw[:4] < "2001" || raw[:4] > "2036") {
			return false
		}
		base, frac, _ := strings.Cut(raw, ".")
		if int64(len(strings.TrimRight(frac, "0"))) > min(s.timeScale, 6) {
			return false
		}
		if s.special == "datetime" || s.special == "smalldatetime" {
			return strings.HasSuffix(base, ":00") && strings.Trim(frac, "0") == ""
		}
	case Text:
		if s.special == "json" || s.special == "jsonb" {
			_, ok := canonicalDocument(v.Text)
			return ok
		}
	}
	return true
}

// Canonicalize object member order and whitespace for comparison only.
// Retain numeric lexemes, array order and strings. No float64 round-trip.
func canonicalDocument(raw string) (string, bool) {
	if !json.Valid([]byte(raw)) || !validJSONUnicode(raw) {
		return "", false
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	if checkJSONValue(decoder, 0) != nil {
		return "", false
	}
	decoder = json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var doc any
	if decoder.Decode(&doc) != nil {
		return "", false
	}
	data, err := json.Marshal(doc)
	return string(data), err == nil
}

func sharedParameter(s typedShape, v Value) (Value, error) {
	if v.Kind == OffsetTimestamp {
		instant, ok := offsetInstant(v.Text)
		if !ok || instant.Nanosecond()%int(time.Microsecond) != 0 {
			return Value{}, fmt.Errorf("instant outside the shared MySQL domain")
		}
		return Value{Kind: LocalTimestamp, Text: instant.Format("2006-01-02T15:04:05.999999")}, nil
	}
	if v.Kind != Text || s.special != "text[]" && s.special != "bigint[]" {
		return v, nil
	}
	if !arrayValue(s.special, v.Text) {
		return Value{}, fmt.Errorf("unsupported array binding")
	}
	body := v.Text[1 : len(v.Text)-1]
	if s.special == "bigint[]" || body == "" {
		v.Text = "[" + body + "]"
	} else {
		data, err := json.Marshal(strings.Split(body, ","))
		if err != nil {
			return Value{}, err
		}
		v.Text = string(data)
	}
	return v, nil
}

// MySQL stores projected arrays in JSON. Validate every element and
// reconstruct the source array spelling without accepting nested values,
// quoted numbers, null elements or a string containing a delimiter.
func sharedArrayObservation(kind, raw string) (string, bool) {
	var items []json.RawMessage
	if json.Unmarshal([]byte(raw), &items) != nil || items == nil {
		return "", false
	}
	parts := make([]string, len(items))
	for i, item := range items {
		if kind == "text[]" {
			if !decodeBoundText(item, &parts[i]) || !neutralText(parts[i], -1) || parts[i] == "" {
				return "", false
			}
		} else {
			parts[i] = string(item)
		}
	}
	v := "{" + strings.Join(parts, ",") + "}"
	return v, arrayValue(kind, v)
}
