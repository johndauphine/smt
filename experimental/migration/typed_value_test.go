package migration

import (
	"database/sql/driver"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func pointer(n int64) *int64 { return &n }

func mixedPostgresCatalog() Catalog {
	c := syntheticRoutes("postgres", "typedlab", true)
	c.Profile.Namespace = "typedlab"
	for i := range c.Settings {
		if c.Settings[i].Name == "server_encoding" {
			c.Settings[i].Value = "UTF8"
		}
	}
	c.Tables[0].ColumnFacts = append(c.Tables[0].ColumnFacts,
		ColumnFact{Name: "code", Ordinal: 3, NativeType: "character varying(64)", Length: pointer(64), Collation: "pg_catalog.C"},
		ColumnFact{Name: "payload", Ordinal: 4, NativeType: "bytea", Nullable: true},
		ColumnFact{Name: "day", Ordinal: 5, NativeType: "date"},
		ColumnFact{Name: "starts", Ordinal: 6, NativeType: "time(3) without time zone", TimeScale: pointer(3)},
		ColumnFact{Name: "moment", Ordinal: 7, NativeType: "timestamp(6) without time zone", TimeScale: pointer(6)})
	c.Tables[1].ColumnFacts = append(c.Tables[1].ColumnFacts,
		ColumnFact{Name: "routecode", Ordinal: 4, NativeType: "character varying(64)", Length: pointer(64), Collation: "pg_catalog.C"})
	c.Tables[0].Objects = append(c.Tables[0].Objects,
		CatalogObject{Name: "uq_route_code", Kind: UniqueObject, Columns: []string{"routeid", "code"}, Enabled: true, Trusted: true})
	for i := range c.Tables[1].Objects {
		if f := &c.Tables[1].Objects[i]; f.Kind == ForeignObject {
			f.Columns, f.RefColumns = []string{"routeid", "routecode"}, []string{"routeid", "code"}
		}
	}
	for i := range c.Tables {
		c.Tables[i] = normalizeTable(c.Tables[i])
	}
	c.Description = describeCatalog(c)
	return c
}

const typedProposal = `{"cases":[{"id":"mixed","steps":[
	{"op":"insert","table":"route","values":{"code":{"bind":"text","value":"café ' / 路線 \uD83D\uDE8C"},"payload":{"bind":"bytes","value":"007fff"},"day":{"bind":"date","value":"2024-02-29"},"starts":{"bind":"time","value":"00:59:59.001234"},"moment":{"bind":"local_timestamp","value":"2024-02-29T23:59:59.999999"}}},
	{"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"routecode":{"from":"route","column":"code"},"stopno":1}}]}]}`

func TestTypedCatalogCompilerAndReadback(t *testing.T) {
	c := mixedPostgresCatalog()
	pg, err := FreezeNames(c, EngineProfile{Engine: c.Engine, Version: c.Profile.Version}, nil)
	if err != nil {
		t.Fatal(err)
	}
	sql, err := renderSourceCopy(c, pg)
	if err != nil {
		t.Fatal(err)
	}
	req := ValidationRequest{Catalog: c, Names: pg, Script: sql}
	if spans, err := ParseScratchDDL(req); err != nil || len(spans) != 2 {
		t.Fatalf("typed native definition was refused: %v / %v", spans, err)
	}
	for _, change := range [][2]string{
		{`pg_catalog."C"`, `public."C"`}, {"WITHOUT TIME ZONE", "WITH TIME ZONE"}, {"BYTEA", "BIGINT"},
		{"VARCHAR(64)", "CHAR(64)"}, {"DATE NOT NULL", "DATE NOT NULL DEFAULT 1"},
		{"TIME(3)", "TIME(7)"},
	} {
		bad := req
		bad.Script = strings.Replace(sql, change[0], change[1], 1)
		if _, err := ParseScratchDDL(bad); err == nil {
			t.Fatalf("unverified domain or syntax was accepted: %v", change)
		}
	}
	different := cloneCatalog(c)
	different.Tables[0].ColumnFacts[5].TimeScale = pointer(2)
	different.Tables[0].ColumnFacts[5].NativeType = "time(2) without time zone"
	actual, err := compareScratchCatalog(c, different, pg, false, nil)
	if err != nil || actual.Fidelity != FidelityDifference {
		t.Fatalf("precision difference was lost: %+v / %v", actual, err)
	}
	cases, err := decodeProposal(typedProposal)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := CompileCase(cases[0], c, pg, pg, []Operation{Insert})
	if err != nil {
		t.Fatal(err)
	}
	step := pair.Source[0]
	if strings.Contains(step.SQL, "café") || strings.Contains(step.SQL, "007fff") ||
		!strings.Contains(step.SQL, "CAST(CAST($2 AS pg_catalog.text) AS date)") ||
		!strings.Contains(step.SQL, "AS timestamp without time zone") {
		t.Fatalf("typed values lost their bind representation: %+v", step)
	}
	args, err := scratchArguments(step.Params, nil)
	if err != nil || !reflect.DeepEqual(args, []any{"café ' / 路線 🚌", "2024-02-29", "2024-02-29T23:59:59.999999", []byte{0, 127, 255}, "00:59:59.001234"}) {
		t.Fatalf("wrong driver binding: %v / %v", args, err)
	}
	args, err = scratchArguments(pair.Source[1].Params, map[int]map[string]Value{1: {"routeid": {Kind: Number, Text: "41"}, "code": {Kind: Text, Text: "路線"}}})
	if err != nil || !reflect.DeepEqual(args, []any{"路線", int64(41)}) {
		t.Fatalf("mixed generated references did not use exact native values: %v / %v", args, err)
	}
	other, _ := FreezeNames(c, EngineProfile{Engine: "mssql", Version: fixtureVersion("mssql")}, nil)
	if _, err := CompileCase(cases[0], c, pg, other, []Operation{Insert}); err == nil {
		t.Fatal("unsupported mixed-type pair passed compilation")
	}
	for _, change := range [][2]string{{"2024-02-29", "2025-02-29"}, {"00:59:59.001234", "24:00:00"},
		{"007fff", "007FFF"}, {"\\uD83D\\uDE8C", "\\uD83D"}, {"T23:59:59.999999", "T23:59:59.9999999Z"}} {
		candidate := strings.Replace(typedProposal, change[0], change[1], 1)
		bad, err := decodeProposal(candidate)
		if err == nil && validCase(bad[0], c, []Operation{Insert}) {
			t.Fatalf("malformed typed value was accepted: %v", change)
		}
	}
	if description, err := modelDescription(c); err != nil || !strings.Contains(description, `"Collation":"pg_catalog.C"`) ||
		strings.Contains(description, "typedlab") {
		t.Fatalf("typed disclosure didn't preserve only schema facts: %s / %v", description, err)
	}
}

func TestTypedNativeObservationPreservesExactUnorderedRows(t *testing.T) {
	c := mixedPostgresCatalog()
	_, source, _, config := scratchFixture(t, "postgres", "postgres", true)
	source.catalog = c
	source.rows["route"] = [][]driver.Value{
		{int64(41), int64(1), "é", []byte{0, 255}, "2024-02-29", "11:22:33.123000", "2024-02-29 11:22:33.123456"},
		{int64(42), int64(1), "é", []byte{}, "2024-02-29", "11:22:33.123", "2024-02-29 11:22:33.123456"},
	}
	conn, err := pinScratch(t.Context(), scratchTestConnector{source, false})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	names, _ := FreezeNames(c, EngineProfile{Engine: "postgres", Version: c.Profile.Version}, nil)
	session := nativeScratchSession{writer: conn, slot: &scratchSlot{trust: config.Source}, catalog: c, names: names, expires: time.Now().Add(time.Minute)}
	tables, err := session.snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	rows := tables[0].Rows
	if rows[0]["payload"] != (Value{Kind: Bytes, Text: "00ff"}) || rows[1]["payload"] != (Value{Kind: Bytes}) ||
		rows[0]["code"].Text == rows[1]["code"].Text || strings.Compare(rows[0]["starts"].Text, rows[1]["starts"].Text) != 0 ||
		rows[0]["moment"].Text != "2024-02-29T11:22:33.123456" {
		t.Fatalf("observation lost type or precision: %+v", rows)
	}
	normalized, ok := normalizeTables(c, tables)
	slices.Reverse(tables[0].Rows)
	reversed, reversedOK := normalizeTables(c, tables)
	if !ok || !reversedOK || !reflect.DeepEqual(normalized, reversed) {
		t.Fatal("typed evidence changed with row ordering")
	}
}

func TestStaticInvokerExpressionIsSeparateFromPlainDDL(t *testing.T) {
	profile := EngineProfile{Engine: "postgres", Version: "16.5"}
	good := "CREATE FUNCTION rowvalue(value BIGINT) RETURNS BIGINT LANGUAGE SQL IMMUTABLE SECURITY INVOKER RETURN value;"
	projection, err := InspectInvokerProjection(profile, good)
	if err != nil || projection.Parameter != "value" || EngineRoutineCapability(profile.Engine, profile.Version).ScratchExecution {
		t.Fatalf("unexpected review-only capability: %+v / %v", projection, err)
	}
	for _, candidate := range []string{
		strings.Replace(good, "INVOKER", "DEFINER", 1), strings.Replace(good, "RETURN value", "RETURN now()", 1),
		strings.Replace(good, "RETURN value", "RETURN (SELECT value FROM app)", 1), good + " DROP TABLE app;",
		"CREATE TRIGGER t BEFORE INSERT ON target EXECUTE FUNCTION rowvalue()",
	} {
		if _, err := InspectInvokerProjection(profile, candidate); err == nil {
			t.Fatalf("unsupported routine crossed static boundary: %s", candidate)
		}
	}
	c := mixedPostgresCatalog()
	names, _ := FreezeNames(c, profile, nil)
	if _, err := ParseScratchDDL(ValidationRequest{Catalog: c, Names: names, Script: good}); err == nil {
		t.Fatal("routine crossed the plain candidate boundary")
	}
}
