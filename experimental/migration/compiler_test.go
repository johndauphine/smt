package migration

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
)

func TestCompilerConformance(t *testing.T) {
	catalog := Catalog{Engine: "mssql", Tables: []Table{
		{Name: "Route", Columns: []string{"ID", "Amount"}},
		{Name: "Stop", Columns: []string{"RouteID", "Amount"}},
	}}
	required := []Operation{Insert, Update, Delete}
	c := Case{ID: "same_actions", Steps: []Action{
		{Op: Insert, Table: "Route", Values: map[string]Value{}},
		{Op: Insert, Table: "Stop", Values: map[string]Value{
			"RouteID": {Kind: Reference, From: "Route", Column: "ID"},
			"Amount":  {Kind: Number, Text: "2.750"},
		}},
		{Op: Update, Table: "Stop", Values: map[string]Value{"Amount": {Kind: Int64, Text: "9223372036854775807"}},
			Where: map[string]Value{"RouteID": {Kind: Null}}},
		{Op: Delete, Table: "Stop", Where: map[string]Value{"Amount": {Kind: Int64, Text: "-1"}}},
	}}
	source, err := FreezeNames(catalog, EngineProfile{Engine: "mssql", Namespace: "lab]one"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		engine, namespace, insert, update, delete string
	}{
		{"postgres", "lab", `INSERT INTO "lab"."stop" ("amount", "routeid") VALUES (2.750, $1)`,
			`UPDATE "lab"."stop" SET "amount" = $1 WHERE "routeid" IS NULL`, `DELETE FROM "lab"."stop" WHERE "amount" = $1`},
		{"mssql", "lab]one", "INSERT INTO [lab]]one].[Stop] ([Amount], [RouteID]) VALUES (2.750, @p1)",
			"UPDATE [lab]]one].[Stop] SET [Amount] = @p1 WHERE [RouteID] IS NULL", "DELETE FROM [lab]]one].[Stop] WHERE [Amount] = @p1"},
		{"mysql", "lab", "INSERT INTO `lab`.`Stop` (`Amount`, `RouteID`) VALUES (2.750, ?)",
			"UPDATE `lab`.`Stop` SET `Amount` = ? WHERE `RouteID` IS NULL", "DELETE FROM `lab`.`Stop` WHERE `Amount` = ?"},
	} {
		t.Run(tt.engine, func(t *testing.T) {
			target, err := FreezeNames(catalog, EngineProfile{Engine: tt.engine, Namespace: tt.namespace}, nil)
			if err != nil {
				t.Fatal(err)
			}
			p, err := CompileCase(c, catalog, source, target, required)
			if err != nil {
				t.Fatal(err)
			}
			if p.Target[1].SQL != tt.insert || p.Target[2].SQL != tt.update || p.Target[3].SQL != tt.delete ||
				p.Target[1].Params[0].Producer != 1 || p.Target[2].Params[0].Value.Text != "9223372036854775807" ||
				p.Target[2].Params[0].Value.Kind != Int64 || p.Source[1].Params[0] != p.Target[1].Params[0] {
				t.Fatalf("compiler changed the action: %+v", p.Target)
			}
			again, err := CompileCase(c, catalog, source, target, required)
			if err != nil || again.Digest != p.Digest {
				t.Fatal("same input produced different compiled actions")
			}
		})
	}
}

func TestCompilerRefusesInvalidBoundsAndNameMaps(t *testing.T) {
	catalog := Catalog{Engine: "mssql", Tables: []Table{{Name: "tab", Columns: []string{"id", "a"}, Constraints: []string{"pk"}}}}
	ops := []Operation{Insert, Delete}
	m, err := FreezeNames(catalog, EngineProfile{Engine: "postgres"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{
		`{"cases":[{"id":"probe","steps":[{"op":"insert","table":"tab","values":{"id":{"bind":"int64","value":"9223372036854775808"}}}]}]}`,
		`{"cases":[{"id":"probe","steps":[{"op":"insert","table":"tab","values":{"id":{"bind":"decimal","value":"2.75"}}}]}]}`,
		`{"cases":[{"id":"probe","steps":[{"op":"delete","table":"tab","where":{}}]}]}`,
		`{"cases":[{"id":"probe","steps":[{"op":"insert","table":"tab","values":{"id":{"from":"tab","column":"id"}}}]}]}`,
		`{"cases":[{"id":"probe","steps":[{"op":"insert","table":"tab","values":{"a":1,"a":2}}]}]}`,
	} {
		cases, err := decodeProposal(raw)
		if err == nil {
			if _, err := CompileCase(cases[0], catalog, m, m, ops); err == nil {
				t.Fatalf("invalid case compiled: %s", raw)
			}
		}
	}
	_, err = FreezeNames(catalog, EngineProfile{Engine: "postgres"}, []NameBinding{{"column", "tab", "id", "a"}})
	if err == nil {
		t.Fatal("physical collision accepted")
	}
	_, err = FreezeNames(catalog, EngineProfile{Engine: "postgres"}, []NameBinding{{"table", "tab", "tab", strings.Repeat("a", 64)}})
	if err == nil {
		t.Fatal("physical truncation accepted")
	}
}

func FuzzDecodeAndCompileNumericCases(f *testing.F) {
	f.Add(`{"cases":[{"id":"probe","steps":[{"op":"insert","table":"tab","values":{"id":2.75}}]}]}`)
	f.Add(`{"cases":[{"id":"probe","steps":[{"op":"insert","table":"tab","values":{"id":{"bind":"int64","value":"21"}}}]}]}`)
	f.Add(`{"cases":[{"id":"probe","steps": [}`)
	catalog := Catalog{Engine: "mssql", Tables: []Table{{Name: "tab", Columns: []string{"id"}}}}
	a, err := FreezeNames(catalog, EngineProfile{Engine: "mssql"}, nil)
	if err != nil {
		f.Fatal(err)
	}
	b, err := FreezeNames(catalog, EngineProfile{Engine: "postgres"}, nil)
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		cases, err := decodeProposal(raw)
		if err != nil {
			return
		}
		for _, c := range cases {
			p, err := CompileCase(c, catalog, a, b, []Operation{Insert, Update, Delete})
			if err != nil {
				continue
			}
			for _, step := range p.Target {
				for _, v := range step.Params {
					if v.Value.Kind == Int64 {
						if _, err := strconv.ParseInt(v.Value.Text, 10, 64); err != nil {
							t.Fatal("invalid native parameter survived validation")
						}
					}
				}
			}
			wire, err := json.Marshal(p)
			if err != nil || len(wire) == 0 || p.Digest == "" {
				t.Fatal("compiled program cannot be stored")
			}
		}
	})
}
