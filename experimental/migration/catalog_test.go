package migration

import (
	"context"
	"database/sql"
	sqlDriver "database/sql/driver"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
)

type catalogFixture struct {
	calls         []string
	omitPrecision bool
}

func (*catalogFixture) Environment(context.Context) (EngineProfile, []Setting, error) {
	return EngineProfile{Engine: "mssql", Version: "16.0"}, []Setting{{"collation", "fixture"}}, nil
}

func (*catalogFixture) TableNames(context.Context, string) ([]string, error) {
	return []string{"omitted", "Route", "Stop"}, nil
}

func (f *catalogFixture) Table(_ context.Context, schema, name string) (Table, []CatalogGap, error) {
	f.calls = append(f.calls, schema+"."+name)
	precision, scale := int64(19), int64(0)
	id := ColumnFact{Name: "ID", Ordinal: 1, NativeType: "bigint", Precision: &precision, Scale: &scale,
		Identity: &IdentityFact{Mode: "identity", Seed: "41", Increment: "3"}}
	if name == "Route" {
		if f.omitPrecision {
			id.Precision = nil
		}
		return Table{Name: name, ColumnFacts: []ColumnFact{id}}, nil, nil
	}
	id.Identity = nil
	return Table{Name: name, ColumnFacts: []ColumnFact{id}, Objects: []CatalogObject{{
		Name: "fk", Kind: ForeignObject, Columns: []string{"ID"}, RefSchema: schema, RefTable: "Route", RefColumns: []string{"ID"},
		Enabled: true, Trusted: true, OnDelete: "NO ACTION", OnUpdate: "NO ACTION",
	}}}, nil, nil
}

func TestScopedMetadataCatalogNormalizesAndBlocksIncompleteFacts(t *testing.T) {
	source := &catalogFixture{}
	reader := ScopedCatalog{Metadata: source, Schema: "Carrier", Include: []string{"route", "Stop"}, Provenance: "fixture"}
	catalog, err := reader.ReadCatalog(t.Context())
	if err != nil || !validCatalog(catalog, "mssql") || len(catalog.Gaps) != 0 {
		t.Fatalf("catalog: %+v, %v", catalog, err)
	}
	if !slices.Equal(source.calls, []string{"Carrier.Route", "Carrier.Stop"}) ||
		!strings.Contains(catalog.Description, `"Increment":"3"`) {
		t.Fatalf("scope or identity lost: %+v, %q", source.calls, catalog.Description)
	}
	copy := cloneCatalog(catalog)
	*copy.Tables[0].ColumnFacts[0].Precision = 9
	copy.Tables[0].ColumnFacts[0].Identity.Seed = "22"
	if *catalog.Tables[0].ColumnFacts[0].Precision != 19 || catalog.Tables[0].ColumnFacts[0].Identity.Seed != "41" {
		t.Fatal("catalog copy shares mutable native facts")
	}
	reader.Include = []string{"Stop"}
	onlyChild, err := reader.ReadCatalog(t.Context())
	if err != nil || len(onlyChild.Gaps) != 1 || onlyChild.Gaps[0].Reason != "foreign_dependency_or_action_unverified" {
		t.Fatalf("missing dependency was silently dropped: %+v, %v", onlyChild.Gaps, err)
	}
	source.omitPrecision = true
	reader.Include = []string{"Route"}
	incomplete, err := reader.ReadCatalog(t.Context())
	if err != nil || len(incomplete.Gaps) != 1 || incomplete.Gaps[0].Reason != "numeric_metadata_incomplete" {
		t.Fatalf("missing exact metadata was silently dropped: %+v, %v", incomplete.Gaps, err)
	}
}

// The database/sql stub exercises the same rows/argument conversion used by
// the live-facing metadata reader, while owning no network or write methods.
type metadataConnector struct {
	t       *testing.T
	queries catalogQueries
	engine  string
	calls   []string
}

func (c *metadataConnector) Driver() sqlDriver.Driver { return nil }
func (c *metadataConnector) Connect(context.Context) (sqlDriver.Conn, error) {
	return metadataConn{c}, nil
}

type metadataConn struct{ f *metadataConnector }

func (metadataConn) Prepare(string) (sqlDriver.Stmt, error) {
	return nil, errors.New("unexpected Prepare")
}
func (metadataConn) Close() error                 { return nil }
func (metadataConn) Begin() (sqlDriver.Tx, error) { return nil, errors.New("unexpected Begin") }
func (c metadataConn) QueryContext(_ context.Context, query string, args []sqlDriver.NamedValue) (sqlDriver.Rows, error) {
	f := c.f
	lower := strings.ToLower(query)
	if strings.Contains(lower, "count(") || strings.Contains(lower, "outside_table") {
		f.t.Fatal("metadata reader touched application data")
	}
	switch query {
	case f.queries.environment:
		f.calls = append(f.calls, "environment")
		v := []sqlDriver.Value{map[string]string{"mssql": "16.0", "postgres": "16.5", "mysql": "8.4.2"}[f.engine]}
		for _, n := range f.queries.settingNames {
			if n == "foreign_key_checks" {
				v = append(v, "1")
			} else {
				v = append(v, n+"_value")
			}
		}
		return metadataResult(len(v), v), nil
	case f.queries.tables:
		if len(args) != 1 || args[0].Value != "lab" {
			f.t.Fatal("table identification was not bound")
		}
		f.calls = append(f.calls, "names")
		return metadataResult(1, []sqlDriver.Value{"outside_table"}, []sqlDriver.Value{"Route"}), nil
	case f.queries.columns, f.queries.objects, f.queries.blockers:
		if len(args) != 2 || args[0].Value != "lab" || args[1].Value != "Route" {
			f.t.Fatal("table details read outside selected schema or scope")
		}
		switch query {
		case f.queries.columns:
			f.calls = append(f.calls, "columns")
			return metadataResult(21, []sqlDriver.Value{"ID", int64(1), "bigint", nil, int64(19), int64(0), nil,
				false, false, nil, "", "", false, nil, nil, nil, nil, nil, nil, false, false}), nil
		case f.queries.objects:
			f.calls = append(f.calls, "objects")
			return metadataResult(15, []sqlDriver.Value{"pk", "primary", int64(1), "ID", false,
				"", "", "", "", "", "", "", true, true, false}), nil
		default:
			f.calls = append(f.calls, "blockers")
			return metadataResult(2), nil
		}
	default:
		f.t.Fatalf("unexpected metadata query %q", query)
		return nil, errors.New("unexpected query")
	}
}

type metadataRows struct {
	n    int
	rows [][]sqlDriver.Value
}

func metadataResult(n int, rows ...[]sqlDriver.Value) *metadataRows { return &metadataRows{n, rows} }
func (r *metadataRows) Columns() []string                           { return make([]string, r.n) }
func (*metadataRows) Close() error                                  { return nil }
func (r *metadataRows) Next(dest []sqlDriver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

func TestNativeMixedColumnFeatureGuards(t *testing.T) {
	// These features share the type and collation of plain columns. Only
	// the feature query can distinguish them before source reproduction.
	for _, tc := range []struct {
		engine  string
		queries catalogQueries
		guards  []string
	}{
		{"mssql", mssqlCatalogQueries, []string{"c.is_masked=1", "c.is_filestream=1"}},
		{"mysql", mysqlCatalogQueries, []string{"c.EXTRA LIKE '%INVISIBLE%'"}},
	} {
		_, columns, ok := strings.Cut(tc.queries.blockers, "'column_features_require_adapter'")
		columns, _, _ = strings.Cut(columns, "UNION ALL")
		for _, guard := range tc.guards {
			if !ok || !strings.Contains(columns, guard) {
				t.Errorf("%s column feature check missing %q", tc.engine, guard)
			}
		}
	}
}

func TestPostgresDefaultLocaleProvider(t *testing.T) {
	for _, query := range []string{postgresCatalogQueries.environment, postgresCatalogQueries.columns} {
		for _, guard := range []string{"db.datcollate=db.datctype", "to_jsonb(db)->>'datlocprovider')='c'", "server_version_num')::integer < 150000"} {
			if !strings.Contains(query, guard) {
				t.Fatalf("missing PostgreSQL locale guard %q", guard)
			}
		}
	}
	c := sharedFixture("postgres", emailCheck)
	c.Settings[0].Value = "unsupported:en_US.utf8"
	if sharedEnvironment(c) {
		t.Fatal("accepted a non-libc database under the libc locale name")
	}
}

func TestNativeMetadataConformance(t *testing.T) {
	for _, tt := range []struct {
		engine  string
		queries catalogQueries
	}{{"mssql", mssqlCatalogQueries}, {"postgres", postgresCatalogQueries}, {"mysql", mysqlCatalogQueries}} {
		t.Run(tt.engine, func(t *testing.T) {
			adapter := &metadataConnector{t: t, engine: tt.engine, queries: tt.queries}
			db := sql.OpenDB(adapter)
			defer db.Close()
			conn, err := db.Conn(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			reader := ScopedCatalog{Metadata: NativeCatalog{Query: conn, Engine: tt.engine, VisibilityAttested: true},
				Schema: "lab", Include: []string{"Route"}, Provenance: "synthetic_native"}
			catalog, err := reader.ReadCatalog(t.Context())
			if err != nil || !validCatalog(catalog, tt.engine) || len(catalog.Gaps) != 0 || len(catalog.Tables) != 1 ||
				!slices.Equal(catalog.Tables[0].Objects[0].Columns, []string{"ID"}) ||
				!slices.Equal(adapter.calls, []string{"environment", "names", "columns", "objects", "blockers"}) {
				t.Fatalf("native adapter failed its metadata contract: %+v, %v", catalog, err)
			}
		})
	}
}
