package migration

import (
	"strings"
	"testing"
)

// A synthetic order-to-payment slice of testdata/crm. The four tables use
// explicit IDs and overlapping composite keys, so MySQL need not add implicit
// FK indexes. No application data or vendor-specific routines enter the lab.
func commerceCatalog(engine, namespace string) Catalog {
	c := Catalog{Version: CatalogVersion, Engine: engine, Provenance: "synthetic_crm_orders",
		Profile:  EngineProfile{Engine: engine, Namespace: namespace, Version: fixtureVersion(engine), FoldNames: engine != "postgres"},
		Settings: fixtureSettings(engine)}
	for i, s := range c.Settings {
		if s.Name == "server_encoding" {
			c.Settings[i].Value = "UTF8"
		}
	}
	integer := func(name string) ColumnFact {
		return ColumnFact{Name: name, NativeType: "bigint", Precision: pointer(19), Scale: pointer(0)}
	}
	money := func(name string, scale int64) ColumnFact {
		return ColumnFact{Name: name, NativeType: "decimal", Precision: pointer(15), Scale: pointer(scale)}
	}
	text := ColumnFact{Name: "display_name"}
	blob := ColumnFact{Name: "receipt", Nullable: true}
	stamp := ColumnFact{Name: "paid_at", TimeScale: pointer(6)}
	switch engine {
	case "postgres":
		text.NativeType, text.Collation = "text", "pg_catalog.C"
		blob.NativeType = "bytea"
		stamp.NativeType = "timestamp(6) without time zone"
	case "mysql":
		text.NativeType, text.Collation = "longtext", "utf8mb4_0900_bin"
		blob.NativeType = "longblob"
		stamp.NativeType = "datetime(6)"
	case "mssql":
		text.NativeType, text.Collation, text.Length = "nvarchar", "Latin1_General_100_BIN2", pointer(-1)
		blob.NativeType, blob.Length = "varbinary", pointer(-1)
		stamp.NativeType = "datetime2"
	}
	credit := money("credit_limit", 2)
	credit.HasDefault, credit.Default = true, "0"
	shipped := stamp
	shipped.Name, shipped.Nullable = "shipped_at", true
	qty := ColumnFact{Name: "quantity", NativeType: "smallint", Precision: pointer(5), Scale: pointer(0), HasDefault: true, Default: "1"}
	itemText := text
	itemText.Name, itemText.Nullable = "description", true
	key := func(name string, cols ...string) CatalogObject {
		k := CatalogObject{Kind: PrimaryObject, Name: "pk_" + name, Columns: cols, Enabled: true, Trusted: true}
		if engine == "mysql" {
			k.Name = "PRIMARY"
		}
		if engine == "mssql" {
			k.Definition = "CLUSTERED"
		}
		return k
	}
	fk := func(name, parent string, cols ...string) CatalogObject {
		return CatalogObject{Kind: ForeignObject, Name: name, Columns: cols, RefColumns: cols, RefSchema: namespace, RefTable: parent, OnUpdate: "CASCADE", OnDelete: "CASCADE", Enabled: true, Trusted: true}
	}
	unique := CatalogObject{Kind: UniqueObject, Name: "uq_customer_account", Columns: []string{"account_no"}, Enabled: true, Trusted: true}
	if engine == "mssql" {
		unique.Definition = "NONCLUSTERED"
	}
	check := CatalogObject{Kind: CheckObject, Name: "ck_item_quantity", Definition: "quantity > 0", Enabled: true, Trusted: true}
	add := func(name string, cols []ColumnFact, objects ...CatalogObject) {
		for i := range cols {
			cols[i].Ordinal = i + 1
		}
		c.Tables = append(c.Tables, normalizeTable(Table{Name: name, ColumnFacts: cols, Objects: objects}))
	}
	add("customers", []ColumnFact{integer("customer_id"), integer("account_no"), text, credit}, key("customers", "customer_id"), unique)
	add("order_items", []ColumnFact{integer("customer_id"), integer("order_id"), integer("line_no"), integer("product_id"), qty, money("unit_price", 4), itemText},
		key("order_items", "customer_id", "order_id", "line_no"), fk("fk_items_order", "orders", "customer_id", "order_id"), check)
	add("orders", []ColumnFact{integer("customer_id"), integer("order_id"), {Name: "order_date", NativeType: "date"}, shipped, money("total_amount", 2)},
		key("orders", "customer_id", "order_id"), fk("fk_order_customer", "customers", "customer_id"))
	add("payments", []ColumnFact{integer("customer_id"), integer("order_id"), integer("payment_no"), stamp, money("amount", 2), blob},
		key("payments", "customer_id", "order_id", "payment_no"), fk("fk_payment_order", "orders", "customer_id", "order_id"))
	c.Description = describeCatalog(c)
	return c
}

const commerceControls = `{"cases":[
 {"id":"smt_mixed_cascade","steps":[
 {"op":"insert","table":"customers","values":{"customer_id":7,"account_no":42,"display_name":{"bind":"text","value":"Café 東京 🛒 O'Brien"}}},
 {"op":"insert","table":"orders","values":{"customer_id":7,"order_id":2,"order_date":{"bind":"date","value":"2024-02-29"},"total_amount":10.25}},
 {"op":"insert","table":"order_items","values":{"customer_id":7,"order_id":2,"line_no":1,"product_id":9001,"unit_price":10.2500}},
 {"op":"insert","table":"payments","values":{"customer_id":7,"order_id":2,"payment_no":1,"paid_at":{"bind":"local_timestamp","value":"2024-02-29T23:59:59.123456"},"amount":10.25,"receipt":{"bind":"bytes","value":"00ff7f80"}}},
 {"op":"update","table":"orders","values":{"order_id":3},"where":{"customer_id":7,"order_id":2}},
 {"op":"delete","table":"customers","where":{"customer_id":7}}]},
 {"id":"smt_mixed_check","steps":[
 {"op":"insert","table":"customers","values":{"customer_id":3,"account_no":21,"display_name":{"bind":"text","value":"Ada"}}},
 {"op":"insert","table":"orders","values":{"customer_id":3,"order_id":4,"order_date":{"bind":"date","value":"2025-01-01"},"total_amount":1.25}},
 {"op":"insert","table":"order_items","values":{"customer_id":3,"order_id":4,"line_no":1,"product_id":777,"unit_price":1.25,"quantity":0}}]}
]}`

func commerceRequest(t *testing.T, cell QualificationCell, version string) Request {
	t.Helper()
	req := matrixRequest(cell, version)
	req.TargetOverrides = nil
	if (cell.Source == "mysql") != (cell.Target == "mysql") {
		for _, name := range []string{"customers", "orders", "order_items", "payments"} {
			logical, physical := "pk_"+name, "PRIMARY"
			if cell.Source == "mysql" {
				logical, physical = physical, logical
			}
			req.TargetOverrides = append(req.TargetOverrides, NameBinding{"constraint", name, logical, physical})
		}
	}
	controls, err := decodeProposal(commerceControls)
	if err != nil {
		t.Fatal(err)
	}
	req.Controls = controls
	return req
}

func commerceDDL(t *testing.T, dst Catalog) string {
	t.Helper()
	profile := dst.Profile
	profile.Namespace = ""
	names, err := FreezeNames(dst, profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	sql, err := renderSourceCopy(dst, names)
	if err != nil {
		t.Fatal(err)
	}
	return sql
}

func TestCommerceMatrix(t *testing.T) {
	for _, cell := range QualificationMatrix() {
		t.Run(cell.Source+"_to_"+cell.Target, func(t *testing.T) {
			src, dst := commerceCatalog(cell.Source, "source"), commerceCatalog(cell.Target, "target")
			req := commerceRequest(t, cell, dst.Profile.Version)
			names, err := FreezeNames(src, req.TargetProfile, req.TargetOverrides)
			if err != nil {
				t.Fatal(err)
			}
			sql := commerceDDL(t, dst)
			program, err := parseScratchDDL(ValidationRequest{Catalog: src, Names: names, Script: sql})
			if err != nil {
				t.Fatal(err)
			}
			if cell.Target == "mysql" && !allowedMySQLProgram(program) {
				t.Fatal("plain commerce tables rejected")
			}
			paired := cell.Source != cell.Target
			build, err := compareScratchCatalog(src, dst, names, paired, nil)
			if err != nil || build.Fidelity != FidelityPass {
				t.Fatalf("unexpected readback %+v / %v", build, err)
			}
			sourceProfile := src.Profile
			sourceProfile.Namespace = ""
			source, err := FreezeNames(src, sourceProfile, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, control := range req.Controls {
				actions, err := CompileCase(control, src, source, names, req.Scope.Required)
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(actions.Target[0].SQL, "Café") || len(actions.Target[0].Params) != 1 {
					t.Fatal("unbound text")
				}
			}
			bad := cloneCatalog(dst)
			col := &bad.Tables[3].ColumnFacts[3]
			col.TimeScale = pointer(3)
			col.NativeType = strings.Replace(col.NativeType, "(6)", "(3)", 1)
			build, err = compareScratchCatalog(src, bad, names, paired, nil)
			if err != nil || build.Fidelity != FidelityDifference {
				t.Fatalf("lost timestamp precision: %+v / %v", build, err)
			}
		})
	}
}

func TestMySQLTableNameIsNotAGrantPattern(t *testing.T) {
	if !mysqlTableName.MatchString("order_items") || slotName("order_items") ||
		allowedMySQLGrants(nil, "order_items", true) {
		t.Fatal("table and grant rules must remain distinct")
	}
	for _, name := range []string{"", "x/y", "db.order_items", "order%items", "x`", "a#p#part", "_orders", strings.Repeat("a", 49)} {
		if mysqlTableName.MatchString(name) {
			t.Fatalf("unsafe table identity %q", name)
		}
	}
}

const commerceProbes = `{"cases":[
 {"id":"customers_crud","steps":[
 {"op":"insert","table":"customers","values":{"customer_id":1,"account_no":42,"display_name":{"bind":"text","value":"Ana"}}},
 {"op":"update","table":"customers","values":{"display_name":{"bind":"text","value":"Sí"}},"where":{"customer_id":1}},
 {"op":"delete","table":"customers","where":{"customer_id":1}}]},
 {"id":"orders_crud","steps":[
 {"op":"insert","table":"customers","values":{"customer_id":1,"account_no":42,"display_name":{"bind":"text","value":"Ana"}}},
 {"op":"insert","table":"orders","values":{"customer_id":1,"order_id":2,"order_date":{"bind":"date","value":"2024-01-01"},"total_amount":12}},
 {"op":"update","table":"orders","values":{"shipped_at":{"bind":"local_timestamp","value":"2024-01-03T13:30:14.600001"}},"where":{"order_id":2}},
 {"op":"delete","table":"orders","where":{"order_id":2}}]},
 {"id":"items_crud","steps":[
 {"op":"insert","table":"customers","values":{"customer_id":1,"account_no":42,"display_name":{"bind":"text","value":"Ana"}}},
 {"op":"insert","table":"orders","values":{"customer_id":1,"order_id":2,"order_date":{"bind":"date","value":"2024-01-01"},"total_amount":12}},
 {"op":"insert","table":"order_items","values":{"customer_id":1,"order_id":2,"line_no":1,"product_id":8,"unit_price":4.5678}},
 {"op":"update","table":"order_items","values":{"quantity":2},"where":{"line_no":1}},
 {"op":"delete","table":"order_items","where":{"line_no":1}}]},
 {"id":"payments_crud","steps":[
 {"op":"insert","table":"customers","values":{"customer_id":1,"account_no":42,"display_name":{"bind":"text","value":"Ana"}}},
 {"op":"insert","table":"orders","values":{"customer_id":1,"order_id":2,"order_date":{"bind":"date","value":"2024-01-01"},"total_amount":12}},
 {"op":"insert","table":"payments","values":{"customer_id":1,"order_id":2,"payment_no":1,"paid_at":{"bind":"local_timestamp","value":"2024-01-01T14:23:00"},"amount":12,"receipt":{"bind":"bytes","value":"0000ff"}}},
 {"op":"update","table":"payments","values":{"receipt":null},"where":{"payment_no":1}},
 {"op":"delete","table":"payments","where":{"payment_no":1}}]}
]}`

func assertCommerceControls(t *testing.T, cases []CaseResult) {
	t.Helper()
	seen := make(map[string]bool)
	for _, c := range cases {
		if !c.Control {
			continue
		}
		if seen[c.ID] {
			t.Fatalf("duplicate mixed control %q", c.ID)
		}
		seen[c.ID] = true
		switch c.ID {
		case "smt_mixed_check":
			if c.Verdict != MatchedRejection || len(c.Target) != 3 || c.Target[2].Reason == nil || c.Target[2].Reason.Category != RejectCheck || c.Target[2].Reason.Object != "ck_item_quantity" {
				t.Fatal("missing named quantity check rejection")
			}
		case "smt_mixed_cascade":
			if c.Verdict != MatchedAcceptance || len(c.Target) != 6 || len(c.Target[4].Tables) != 4 || len(c.Target[5].Tables) != 4 {
				t.Fatal("missing cascade observations")
			}
			for _, table := range c.Target[4].Tables {
				if len(table.Rows) != 1 {
					t.Fatal("missing row before cascade deletion")
				}
				row := table.Rows[0]
				if table.Table != "customers" && row["order_id"].Text != "3" {
					t.Fatal("order key update did not cascade")
				}
				switch table.Table {
				case "customers":
					if row["display_name"].Text != "Café 東京 🛒 O'Brien" || row["credit_limit"].Text != "0" {
						t.Fatal("Unicode or default changed")
					}
				case "orders":
					if row["order_date"].Text != "2024-02-29" || row["shipped_at"].Kind != Null {
						t.Fatal("leap day or null changed")
					}
				case "payments":
					if row["receipt"].Text != "00ff7f80" || row["paid_at"].Text != "2024-02-29T23:59:59.123456" {
						t.Fatal("bytes or timestamp changed")
					}
				case "order_items":
					if row["unit_price"].Text != "10.25" || row["quantity"].Text != "1" {
						t.Fatal("decimal or quantity changed")
					}
				}
			}
			for _, table := range c.Target[5].Tables {
				if len(table.Rows) != 0 {
					t.Fatal("delete did not cascade")
				}
			}
		default:
			t.Fatal("unexpected control")
		}
	}
	if len(seen) != 2 {
		t.Fatal("missing mixed controls")
	}
}

func TestMixedColumnBoundaries(t *testing.T) {
	for engine, changes := range map[string][][2]string{
		"mysql":    {{"LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin", "LONGTEXT"}, {"utf8mb4_0900_bin", "utf8mb4_general_ci"}, {"LONGBLOB", "BLOB"}, {"DATETIME(6)", "TIMESTAMP(6)"}, {"DATETIME(6)", "DATETIME(7)"}, {"DATETIME(6)", "DATETIME"}},
		"mssql":    {{"NVARCHAR(MAX)", "NVARCHAR(255)"}, {"Latin1_General_100_BIN2", "Latin1_General_100_CI_AS"}, {"VARBINARY(MAX)", "BINARY(64)"}, {"DATETIME2(6)", "DATETIMEOFFSET(6)"}, {"DATETIME2(6)", "DATETIME2(7)"}, {"DATETIME2(6)", "DATETIME2"}},
		"postgres": {{"TEXT COLLATE", "VARCHAR(200) COLLATE"}, {"BYTEA", "LONG BLOB"}, {"TIMESTAMP(6) WITHOUT TIME ZONE", "TIMESTAMP(6) WITH TIME ZONE"}},
	} {
		t.Run(engine, func(t *testing.T) {
			srcEngine := "postgres"
			if engine == "postgres" {
				srcEngine = "mysql"
			}
			src, dst := commerceCatalog(srcEngine, "a"), commerceCatalog(engine, "b")
			req := commerceRequest(t, QualificationCell{Source: srcEngine, Target: engine}, dst.Profile.Version)
			names, err := FreezeNames(src, req.TargetProfile, req.TargetOverrides)
			if err != nil {
				t.Fatal(err)
			}
			sql := commerceDDL(t, dst)
			for _, change := range changes {
				altered := strings.Replace(sql, change[0], change[1], 1)
				if altered == sql {
					t.Fatalf("mutation missed %s", change[0])
				}
				if _, err := ParseScratchDDL(ValidationRequest{Catalog: src, Names: names, Script: altered}); err == nil {
					t.Errorf("unexpected typed DDL accepted: %s", change[1])
				}
			}
			description, err := modelDescription(dst)
			if err != nil || !strings.Contains(description, dst.Tables[0].ColumnFacts[2].Collation) {
				t.Fatal("safe collation missing from disclosure")
			}
			// A collation outside the neutral allowlist stays a gap; an
			// allowlisted one is admitted only as neutral text, whose values
			// are confined to the neutral alphabet.
			dst.Tables[0].ColumnFacts[2].Collation = "unverified"
			if len(assessFacts(dst)) == 0 {
				t.Fatal("unrecognized text collation admitted")
			}
			dst.Tables[0].ColumnFacts[2].Collation = map[string]string{
				"postgres": "other:en-x-icu", "mssql": "Latin1_General_CI_AS", "mysql": "utf8mb4_0900_ai_ci"}[engine]
			if shape, typed := columnTypedShape(dst.Engine, dst.Tables[0].ColumnFacts[2]); !typed || !shape.neutral {
				t.Fatal("allowlisted text collation not confined to neutral values")
			}
		})
	}
}

func TestMixedPairPreflight(t *testing.T) {
	c := commerceCatalog("postgres", "src")
	for _, field := range []ColumnFact{
		{NativeType: "time(6) without time zone", TimeScale: pointer(6)},
		{NativeType: "character varying(16)", Length: pointer(16), Collation: "pg_catalog.C"},
		{NativeType: "character varying", Collation: "pg_catalog.C"},
	} {
		c.Tables[0].ColumnFacts[2] = field
		if typedPairAllowed(c, "mssql") || typedPairAllowed(c, "mysql") || !typedPairAllowed(c, "postgres") {
			t.Fatalf("unexpected cross-engine admission for %v", field.NativeType)
		}
	}
	c = commerceCatalog("mssql", "src")
	c.Tables[0].Objects = append(c.Tables[0].Objects, CatalogObject{Kind: IndexObject, Columns: []string{"display_name"}})
	if typedPairAllowed(c, "postgres") {
		t.Fatal("portable large text keys require an independent adapter")
	}
	for _, col := range []ColumnFact{
		{NativeType: "datetime2", TimeScale: pointer(7)},
		{NativeType: "varbinary", Length: pointer(4)},
		{NativeType: "timestamp"},
	} {
		if _, ok := columnTypedShape("mssql", col); ok {
			t.Fatalf("unsupported SQL Server type admitted: %v", col)
		}
	}
	// Bounded binary-collated text is admitted only as neutral text: its
	// values are confined to the neutral alphabet, so the collation is moot.
	if shape, ok := columnTypedShape("mssql", ColumnFact{NativeType: "nvarchar", Length: pointer(200), Collation: sqlServerTextCollation}); !ok || !shape.neutral {
		t.Fatal("bounded binary SQL Server text not admitted as neutral text")
	}
	for _, col := range []ColumnFact{
		{NativeType: "datetime(6)", TimeScale: pointer(3)},
		{NativeType: "timestamp(6)", TimeScale: pointer(6)},
	} {
		if _, ok := columnTypedShape("mysql", col); ok {
			t.Fatalf("unsupported MySQL type admitted: %v", col)
		}
	}
	if shape, ok := columnTypedShape("mysql", ColumnFact{NativeType: "longtext", Collation: "utf8mb4_general_ci"}); !ok || !shape.neutral {
		t.Fatal("non-binary MySQL longtext is not neutral text")
	}
}
