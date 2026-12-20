package migration

// Shared-domain adapters must preserve every observed value. They must
// reject a representation that would lose precision or element boundaries.

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSharedArrayRoundTrip(t *testing.T) {
	for _, tc := range []struct{ kind, pg, wire string }{
		{"text[]", "{}", "[]"},
		{"text[]", "{red,b2}", `["red","b2"]`},
		{"bigint[]", "{-9223372036854775808,9223372036854775807}", "[-9223372036854775808,9223372036854775807]"},
	} {
		v, err := sharedParameter(typedShape{special: tc.kind}, Value{Kind: Text, Text: tc.pg})
		if err != nil || v.Text != tc.wire || v.Kind != Text {
			t.Fatal(v, err)
		}
		if got, ok := sharedArrayObservation(tc.kind, v.Text); !ok || got != tc.pg {
			t.Fatal(got, ok)
		}
	}
	for _, raw := range []string{`null`, `[""]`, `["a,b"]`, `["null"]`, `[null]`, `[[1]]`, `[9223372036854775808]`, `["a}"]`} {
		for _, kind := range []string{"text[]", "bigint[]"} {
			if value, ok := sharedArrayObservation(kind, raw); ok {
				t.Errorf("accepted %s as %s %q", raw, kind, value)
			}
		}
	}
	if _, ok := sharedArrayObservation("bigint[]", `["1"]`); ok {
		t.Fatal("converted a string to an integer")
	}
}

func TestSharedDocumentEvidence(t *testing.T) {
	c := Catalog{Engine: "postgres", Tables: []Table{{Name: "items", Columns: []string{"payload"}, ColumnFacts: []ColumnFact{{Name: "payload", NativeType: "jsonb"}}}}}
	snap := func(raw string) []TableSnapshot {
		return []TableSnapshot{{Table: "items", Rows: []map[string]Value{{"payload": {Kind: Text, Text: raw}}}}}
	}
	a := snap(`{"a":[1,2],"b":9007199254740993}`)
	b := snap(`{"b": 9007199254740993, "a": [1, 2]}`)
	before := jsonDigest(a)
	if sameEffects(c, false, a, b) || !sameEffects(c, true, a, b) || before != jsonDigest(a) {
		t.Fatal("comparison changed evidence or strict mode")
	}
	for _, raw := range []string{
		`{"b":9007199254740992,"a":[1,2]}`,
		`{"a":[2,1],"b":9007199254740993}`,
		`{"b":9007199254740993,"a":0,"a":[1,2]}`,
		`{"b":"9007199254740993","a":[1,2]}`,
	} {
		if sameEffects(c, true, a, snap(raw)) {
			t.Error("masked a change", raw)
		}
	}
}

func TestSharedDocumentUnicode(t *testing.T) {
	shape := typedShape{kind: Text, special: "jsonb"}
	for _, raw := range []string{`{"x":"\ud800"}`, `{"x":"\udfff"}`, `{"\ud800":"x"}`, `["a\ud800\u0062"]`, "[\"\xff\"]"} {
		if _, ok := canonicalDocument(raw); ok || shape.accepts(raw) {
			t.Errorf("accepted a lossy JSON document %q", raw)
		}
	}
	for _, raw := range []string{`{"x":"\ud83d\ude00"}`, `{"x":"\\ud800"}`, `{"x":"\ufffd"}`} {
		if _, ok := canonicalDocument(raw); !ok || !shape.accepts(raw) {
			t.Errorf("rejected a valid document %q", raw)
		}
	}
}

func TestSharedTemporalReferences(t *testing.T) {
	c := Catalog{Version: CatalogVersion, Engine: "mssql", Tables: []Table{
		{Name: "a", Columns: []string{"dt"}, ColumnFacts: []ColumnFact{{Name: "dt", NativeType: "datetime2", TimeScale: pointer(6)}}},
		{Name: "b", Columns: []string{"dt"}, ColumnFacts: []ColumnFact{{Name: "dt", NativeType: "datetime2", TimeScale: pointer(0)}}},
	}}
	p := EngineProfile{Engine: "postgres", SharedInserts: true}
	test := Case{ID: "reference", Steps: []Action{
		{Op: Insert, Table: "a", Values: map[string]Value{"dt": {Kind: LocalTimestamp, Text: "2025-01-01T12:00:00.123456"}}},
		{Op: Insert, Table: "b", Values: map[string]Value{"dt": {Kind: Reference, From: "a", Column: "dt"}}},
	}}
	scope := []Operation{Insert}
	if !validCase(test, c, scope) {
		t.Fatal("invalid reference fixture")
	}
	if f := reviewSharedCases([]Case{test}, c, p); f.Issue != "outside_shared_insert_domain" || f.Step != 2 || f.Column != "dt" {
		t.Errorf("narrowing reference accepted: %+v", f)
	}
	for _, n := range []int64{6, 7} {
		c.Tables[1].ColumnFacts[0].TimeScale = pointer(n)
		if f := reviewSharedCases([]Case{test}, c, p); f.Issue != "" {
			t.Errorf("lossless reference refused: %+v", f)
		}
	}
	first := &c.Tables[0].ColumnFacts[0]
	first.HasDefault, first.Default = true, "(sysutcdatetime())"
	if !columnClockDefault(c.Engine, *first) {
		t.Fatal("invalid clock fixture")
	}
	for range 2 {
		if validCase(test, c, scope) {
			t.Error("presence mask used as a reference value")
		}
		delete(test.Steps[0].Values, "dt")
	}
}

func TestSharedTemporalLiteralDefault(t *testing.T) {
	col := ColumnFact{Name: "dt", NativeType: "date", Default: "'1999-01-01'::date", HasDefault: true}
	c := Catalog{Engine: "postgres", Tables: []Table{{Name: "a", ColumnFacts: []ColumnFact{col}}}}
	test := Case{Steps: []Action{{Op: Insert, Table: "a", Values: map[string]Value{}}}}
	p := EngineProfile{Engine: "mysql", SharedInserts: true}
	if f := reviewSharedCases([]Case{test}, c, p); f.Issue != "outside_shared_insert_domain" || f.Column != "dt" {
		t.Fatalf("omitted out-of-scope default accepted: %+v", f)
	}
	test.Steps[0].Values["dt"] = Value{Kind: Date, Text: "2026-01-01"}
	if f := reviewSharedCases([]Case{test}, c, p); f.Issue != "" {
		t.Fatalf("explicit date refused: %+v", f)
	}
}

func TestSharedWriteSelectorDomain(t *testing.T) {
	c, scope, scenario := writeScenario(t)
	p := EngineProfile{Engine: "mysql", SharedWrites: true}
	// Shared MySQL timestamps require adapting an instant to a UTC
	// wall-clock value. A row reference is only resolved after compilation.
	col := &c.Tables[0].ColumnFacts[0]
	col.NativeType, col.TimeScale = "timestamp with time zone", pointer(6)
	col.Precision, col.Scale = nil, nil
	scenario.Steps[7].Values["id"] = Value{Kind: OffsetTimestamp, Text: "2026-04-07T14:00:00Z"}
	if !validCase(scenario, c, scope) {
		t.Fatal("bad reference fixture")
	}
	if targetPairAllowed(c, p, scope) {
		t.Error("admitted a shared write key without a target binding")
	}
	if !targetPairAllowed(c, EngineProfile{Engine: "mysql", SharedInserts: true}, scope[:1]) {
		t.Error("blocked a supported insert-only key")
	}
	if f := reviewSharedCases([]Case{scenario}, c, p); f.Issue != "outside_shared_write_domain" || f.Operation != Update || f.Column != "id" {
		t.Fatalf("missing selector finding %+v", f)
	}
}

func TestSharedTimeAndIdentityFeedback(t *testing.T) {
	s := typedShape{kind: OffsetTimestamp, timeScale: 7}
	instant := Value{Kind: OffsetTimestamp, Text: "2025-01-02T01:00:00.123456+02:00"}
	v, err := sharedParameter(s, instant)
	if err != nil || v.Kind != LocalTimestamp || v.Text != "2025-01-01T23:00:00.123456" {
		t.Fatal(v, err)
	}
	instant.Text = "2024-01-02T10:00:00.1234567Z"
	if sharedValueFits(s, instant, "mysql") {
		t.Fatal("rounded a seven-digit instant")
	}
	if _, err := sharedParameter(s, instant); err == nil {
		t.Fatal("lossy MySQL value bound")
	}
	c := Catalog{Engine: "mssql", Tables: []Table{{Name: "contacts", ColumnFacts: []ColumnFact{
		{Name: "ts", NativeType: "datetimeoffset", TimeScale: pointer(7)},
		{Name: "id", Identity: &IdentityFact{}},
	}}}}
	target := EngineProfile{Engine: "mysql", SharedInserts: true}
	for name, v := range map[string]Value{"ts": instant, "id": {Kind: Number, Text: "5"}} {
		cases := []Case{{Steps: []Action{{Op: Insert, Table: "contacts", Values: map[string]Value{name: v}}}}}
		feedback := reviewSharedCases(cases, c, target)
		encoded, err := json.Marshal(feedback)
		if err != nil {
			t.Fatal(err)
		}
		if feedback.Issue != "outside_shared_insert_domain" || feedback.Step != 1 || feedback.Column != name || feedback.CasePosition != 1 || name == "ts" && strings.Contains(string(encoded), v.Text) {
			t.Fatal(feedback)
		}
		if reviewSharedCases(cases, c, EngineProfile{Engine: "mssql"}).Issue != "" {
			t.Fatal("native case restricted")
		}
	}
}

func TestSharedReadbackPrecisionAndOptions(t *testing.T) {
	c := sharedFixture("mssql", "([label]=upper([label]))")
	stamp := ColumnFact{Name: "at", Ordinal: 3, NativeType: "datetime2", TimeScale: pointer(7)}
	c.Tables[0].ColumnFacts = append(c.Tables[0].ColumnFacts, stamp)
	c.Tables[0] = normalizeTable(c.Tables[0])
	c.Description = describeCatalog(c)
	names := sharedNames(t, c, "postgres")
	seen := sharedFixture("postgres", "CHECK (((label)::text = upper((label)::text)))")
	stamp.NativeType = "timestamp(6) without time zone"
	stamp.TimeScale = pointer(6)
	seen.Tables[0].ColumnFacts = append(seen.Tables[0].ColumnFacts, stamp)
	seen.Tables[0] = normalizeTable(seen.Tables[0])
	assertSharedBuild(t, c, seen, names, true)
	seen.Tables[0].ColumnFacts[2].TimeScale = pointer(3)
	seen.Tables[0].ColumnFacts[2].NativeType = "timestamp(3) without time zone"
	assertSharedBuild(t, c, seen, names, false)
}

func TestSharedProposalRepairAndBudget(t *testing.T) {
	c := sharedFixture("mssql", "([label]=upper([label]))")
	stamp := ColumnFact{Name: "stamp", Ordinal: 3, NativeType: "datetime2", TimeScale: pointer(7)}
	c.Tables[0].ColumnFacts = append(c.Tables[0].ColumnFacts, stamp)
	c.Tables[0] = normalizeTable(c.Tables[0])
	c.Description = describeCatalog(c)
	target := sharedNames(t, c, "postgres")
	b := Bundle{Catalog: c, TargetNames: target, Hybrid: true, Report: Report{SourceEngine: c.Engine, TargetEngine: "postgres", Required: []Operation{Insert}, Limitations: sharedLimits(c, "postgres")}}
	const raw = `{"cases":[{"id":"new_item","steps":[{"op":"insert","table":"items","values":{"label":{"bind":"text","value":"ABC"},"other":{"bind":"text","value":"xyz"},"stamp":{"bind":"local_timestamp","value":"2024-01-02T10:00:00.1234567"}}}]}]}`
	for _, budget := range []int{0, 1} {
		run := b
		model := scratchFixtureModel(func(r ModelRequest) (string, error) {
			if r.Role != TestAuthor || r.Correction != nil || len(r.TargetNames) != 0 || r.TargetProfile.SharedInserts || !strings.Contains(r.Instructions, sharedAuthorInstructions) {
				t.Fatal("shared test author context")
			}
			if r.TestFeedback == nil {
				return raw, nil
			}
			if r.TestFeedback.Issue != "outside_shared_insert_domain" || r.TestFeedback.Column != "stamp" {
				t.Fatal(r.TestFeedback)
			}
			return strings.Replace(raw, ".1234567", ".123456", 1), nil
		})
		cases, err := proposeTests(t.Context(), &run, model, budget)
		if run.Report.TestCalls != budget+1 || len(run.Report.TestRepairs) != budget {
			t.Fatal("repair budget")
		}
		if budget == 0 {
			if err == nil || len(cases) != 0 {
				t.Fatal("rounded or replaced a value with no repair budget")
			}
		} else if err != nil || len(cases) != 1 || cases[0].Steps[0].Values["stamp"].Text != "2024-01-02T10:00:00.123456" {
			t.Fatal(cases, err)
		}
	}
}
