package migration

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	gomssql "github.com/microsoft/go-mssqldb"
)

type fakeScratchDB struct {
	t                                                      *testing.T
	trust                                                  scratchSlotTrust
	catalog                                                Catalog
	created                                                map[string]string
	rows                                                   map[string][][]driver.Value
	ddl                                                    []string
	args                                                   [][]driver.NamedValue
	lock, badMarker, broadGrants, failDrop, switchIdentity bool
	next, generation                                       int
	explicitOK                                             bool
	forcedInventory                                        []string
	differentWriterSettings                                bool
	metadataLocked, failMetadataLock, replaceWhenLocked    bool
	denyIdentity, partitioned, wrongStorage                bool
	cancelOnWrite                                          context.CancelFunc
	// rebuildOnAlter gives a table a new identity on ALTER TABLE, as MySQL's
	// copy algorithm does; alterTouchesOther changes another table's too.
	rebuildOnAlter, alterTouchesOther bool
	// wrongDefaultSchema reports a session default schema (SCHEMA_NAME() on
	// SQL Server, current_schema() on PostgreSQL, DATABASE() on MySQL) other
	// than the leased namespace, while every other identity fact matches.
	wrongDefaultSchema bool
	// rejectAlter refuses every ALTER TABLE with this error and leaves the
	// tables alone; replaceOnReject also gives an existing table a new
	// identity, as if the refused statement had not been atomic.
	rejectAlter     error
	replaceOnReject bool
	// rejectContaining, when set, limits rejectAlter to ALTER TABLE
	// statements holding this text, such as one hybrid fill.
	rejectContaining string
	// rejectFirstCreate refuses the first CREATE TABLE of a lease with this
	// error; lockLostOnReject makes the lease lock read as released after
	// any such refusal, as when the error ended the session.
	rejectFirstCreate error
	lockLostOnReject  bool
	lockLost          bool
}

const fixtureMarkerA = "1111111111111111111111111111111111111111111111111111111111111111"
const fixtureMarkerB = "2222222222222222222222222222222222222222222222222222222222222222"

func fakeTrust(engine, slot, marker string) scratchSlotTrust {
	return scratchSlotTrust{
		Resource:  scratchResource{engine, "server-" + slot, "dbid-" + slot, slot},
		Route:     scratchRoute{Address: "127.0.0.1:5432", ServerName: "scratch.invalid", SPKISHA256: sha(slot), RootPEM: []byte("not used by fake transport")},
		Namespace: slot, NamespaceID: "nsid-" + slot, MarkerSHA256: sha(marker), Version: fixtureVersion(engine),
		BuilderPrincipal: "builder" + slot, WriterPrincipal: "writer" + slot,
		Builder: scratchLogin{"builder" + slot, "fixture"}, Writer: scratchLogin{"writer" + slot, "fixture"},
	}
}

func scratchFixture(t *testing.T, source, target string, identity bool) (*nativeScratch, *fakeScratchDB, *fakeScratchDB, nativeScratchConfig) {
	t.Helper()
	a, b := fakeTrust(source, "scratcheast", fixtureMarkerA), fakeTrust(target, "scratchwest", fixtureMarkerB)
	newDB := func(slot scratchSlotTrust) *fakeScratchDB {
		if slot.Resource.Engine == "mysql" {
			slot.BuilderPrincipal = slot.Builder.User + "@fixture"
			slot.WriterPrincipal = slot.Writer.User + "@fixture"
			slot.NamespaceID, slot.Resource.DatabaseID = slot.Namespace, slot.Resource.Database
			slot.MySQLIdentity = MySQLIdentityTrust{"admin@localhost", sha("fixture definition"), "99"}
		}
		c := syntheticRoutes(slot.Resource.Engine, slot.Namespace, identity)
		return &fakeScratchDB{t: t, trust: slot, catalog: c, created: make(map[string]string), rows: make(map[string][][]driver.Value)}
	}
	first, last := newDB(a), newDB(b)
	config := nativeScratchConfig{Source: first.trust, Target: last.trust}
	connect := func(ctx context.Context, slot scratchSlotTrust, builder bool) (*pinnedScratch, error) {
		db := first
		if slot.Resource.Server == last.trust.Resource.Server {
			db = last
		}
		return pinScratch(ctx, scratchTestConnector{db, builder})
	}
	factory, err := newScratchWithConnector(config, connect)
	if err != nil {
		t.Fatal(err)
	}
	return factory, first, last, config
}

type scratchTestConnector struct {
	db      *fakeScratchDB
	builder bool
}

func (c scratchTestConnector) Driver() driver.Driver { return nil }
func (c scratchTestConnector) Connect(context.Context) (driver.Conn, error) {
	return &scratchTestConn{db: c.db, builder: c.builder}, nil
}

type scratchTestConn struct {
	db      *fakeScratchDB
	builder bool
}

func (*scratchTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected scratch Prepare")
}
func (*scratchTestConn) Begin() (driver.Tx, error) {
	return nil, errors.New("unexpected scratch Begin")
}
func (*scratchTestConn) Close() error { return nil }

func (c *scratchTestConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	d := c.db
	q := scratchDialectSQL(d.trust)
	if slices.Contains(q.setup, query) {
		return driver.RowsAffected(0), nil
	}
	if c.builder && d.lock {
		switch {
		case query == freshMySQLStats && d.trust.Resource.Engine == "mysql":
			return driver.RowsAffected(0), nil
		case d.rejectFirstCreate != nil && strings.HasPrefix(query, "CREATE TABLE ") && len(d.created) == 0:
			d.lockLost = d.lockLostOnReject
			return nil, d.rejectFirstCreate
		case strings.HasPrefix(query, "LOCK TABLES "):
			if d.failMetadataLock {
				return nil, errors.New("metadata lock timeout")
			}
			if query != "LOCK TABLES `"+d.trust.Namespace+"`.`route` WRITE, `"+d.trust.Namespace+"`.`stop` WRITE" {
				d.t.Fatal("unexpected set, order or scope of metadata locks")
			}
			d.metadataLocked = true
			if d.replaceWhenLocked {
				d.created["route"] = "112"
			}
			return driver.RowsAffected(0), nil
		case query == "UNLOCK TABLES":
			d.metadataLocked = false
			return driver.RowsAffected(0), nil
		case strings.HasPrefix(query, "CREATE TABLE "):
			for _, table := range d.catalog.Tables {
				name := dialectFor(d.trust.Resource.Engine).QuoteIdentifier(table.Name)
				if strings.HasPrefix(query, "CREATE TABLE "+name+" ") {
					d.generation++
					d.created[table.Name] = strconv.Itoa(d.generation)
					d.rows[table.Name] = nil
					if table.Name == "route" {
						d.next = 41
						d.explicitOK = strings.Contains(query, "BY DEFAULT")
					}
					d.ddl = append(d.ddl, query)
					return driver.RowsAffected(0), nil
				}
			}
		case strings.HasPrefix(query, "ALTER TABLE ") || strings.HasPrefix(query, "CREATE INDEX ") || strings.HasPrefix(query, "CREATE UNIQUE INDEX "):
			// Deterministic programs add side objects after their tables.
			if d.rejectAlter != nil && strings.HasPrefix(query, "ALTER TABLE ") &&
				(d.rejectContaining == "" || strings.Contains(query, d.rejectContaining)) {
				if d.replaceOnReject {
					for name := range d.created {
						d.created[name] = "888"
					}
				}
				d.lockLost = d.lockLostOnReject
				return nil, d.rejectAlter
			}
			for _, table := range d.catalog.Tables {
				name := dialectFor(d.trust.Resource.Engine).QuoteIdentifier(table.Name)
				if !strings.HasPrefix(query, "ALTER TABLE "+name+" ") || d.created[table.Name] == "" {
					continue
				}
				if d.rebuildOnAlter {
					d.generation++
					d.created[table.Name] = strconv.Itoa(d.generation + 100)
				}
				if d.alterTouchesOther {
					for other := range d.created {
						if other != table.Name {
							d.created[other] = "777"
						}
					}
				}
				d.ddl = append(d.ddl, query)
				return driver.RowsAffected(0), nil
			}
		case strings.HasPrefix(query, "DROP TABLE "):
			if d.trust.Resource.Engine == "mysql" && !d.metadataLocked {
				d.t.Fatal("MySQL table removal ran before metadata lock")
			}
			if d.failDrop {
				return nil, errors.New("uncertain drop")
			}
			for _, table := range d.catalog.Tables {
				if query == "DROP TABLE "+dialectFor(d.trust.Resource.Engine).QualifyTable(d.trust.Namespace, table.Name) {
					delete(d.created, table.Name)
					delete(d.rows, table.Name)
					d.ddl = append(d.ddl, query)
					return driver.RowsAffected(0), nil
				}
			}
		}
	} else if !c.builder && d.lock && strings.HasPrefix(query, "INSERT INTO ") {
		d.args = append(d.args, slices.Clone(args))
		if d.cancelOnWrite != nil {
			d.cancelOnWrite()
			return nil, context.Canceled
		}
		dialect := dialectFor(d.trust.Resource.Engine)
		if strings.HasPrefix(query, "INSERT INTO "+dialect.QuoteIdentifier("route")) {
			id := int64(d.next)
			if len(args) > 0 {
				id = args[0].Value.(int64)
			} else if strings.Contains(query, "100") {
				id = 100
			}
			if id == 100 && d.catalog.Tables[0].ColumnFacts[0].Identity != nil && !d.explicitOK {
				if d.trust.Resource.Engine == "postgres" {
					return nil, &pgconn.PgError{Code: "428C9"}
				}
				return nil, gomssql.Error{Number: 544}
			}
			d.next += 3
			d.rows["route"] = append(d.rows["route"], []driver.Value{id, int64(1)})
			return driver.RowsAffected(1), nil
		}
		if strings.HasPrefix(query, "INSERT INTO "+dialect.QuoteIdentifier("stop")) {
			stop, id := int64(1), int64(41)
			if len(args) > 0 {
				id = args[0].Value.(int64)
			}
			if strings.Contains(query, "2.75") {
				stop = 3
				if d.trust.Resource.Engine == "mssql" {
					stop = 2
				}
			}
			if len(d.rows["route"]) == 0 {
				switch d.trust.Resource.Engine {
				case "postgres":
					return nil, &pgconn.PgError{Code: "23503", TableName: "stop", ConstraintName: "fk_stop_routeid"}
				case "mysql":
					return nil, &gomysql.MySQLError{Number: 1452, Message: "CONSTRAINT `fk_stop_routeid`"}
				default:
					return nil, gomssql.Error{Number: 547, Message: `constraint "fk_stop_routeid"`}
				}
			}
			d.rows["stop"] = append(d.rows["stop"], []driver.Value{id, stop, "12.35"})
			return driver.RowsAffected(1), nil
		}
	}
	d.t.Fatalf("unexpected SQL on builder=%t, leased=%t: %s", c.builder, d.lock, query)
	return nil, errors.New("unexpected fake SQL")
}

func (c *scratchTestConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	d := c.db
	slot := d.trust
	engine := slot.Resource.Engine
	q := scratchDialectSQL(slot)
	switch query {
	case q.identity:
		role, login := slot.WriterPrincipal, slot.Writer.User
		if c.builder {
			role, login = slot.BuilderPrincipal, slot.Builder.User
		}
		server := slot.Resource.Server
		if d.switchIdentity {
			server = "different-server"
		}
		namespace, resolved := slot.Namespace, slot.Namespace
		if d.wrongDefaultSchema {
			namespace, resolved = "dbo", "dbo"
		}
		return metadataResult(9, []driver.Value{server, slot.Resource.DatabaseID, slot.Resource.Database, namespace, role, login, slot.Version, resolved, slot.NamespaceID}), nil
	case q.marker:
		marker := fixtureMarkerA
		if slot.Namespace == "scratchwest" {
			marker = fixtureMarkerB
		}
		if d.badMarker {
			marker = sha("unauthorized-slot")
		}
		return metadataResult(1, []driver.Value{marker}), nil
	case pgScratchPrivileges, mssqlScratchPrivileges:
		return metadataResult(1, []driver.Value{!d.broadGrants}), nil
	case "SHOW GRANTS FOR CURRENT_USER":
		privs := "SELECT, INSERT, UPDATE, DELETE"
		if c.builder {
			privs = "SELECT, CREATE, DROP, REFERENCES, INDEX, LOCK TABLES"
		}
		if d.broadGrants {
			privs = "ALL PRIVILEGES"
		}
		return metadataResult(1, []driver.Value{"GRANT USAGE ON *.* TO `fixture`@`localhost`"},
			[]driver.Value{"GRANT SELECT ON `smtguard`.`lab_slot` TO `fixture`@`localhost`"},
			[]driver.Value{"GRANT SELECT, SHOW VIEW ON " + mysqlIdentityView(slot.Namespace) + " TO `fixture`@`localhost`"},
			[]driver.Value{"GRANT " + privs + " ON `" + slot.Resource.Database + "`.* TO `fixture`@`localhost`"}), nil
	case q.lock:
		if d.lock {
			return metadataResult(1, []driver.Value{false}), nil
		}
		d.lock = true
		return metadataResult(1, []driver.Value{true}), nil
	case q.unlock:
		d.lock = false
		return metadataResult(1, []driver.Value{true}), nil
	case q.inventory:
		var rows [][]driver.Value
		for name := range d.created {
			rows = append(rows, []driver.Value{name})
		}
		for _, name := range d.forcedInventory {
			rows = append(rows, []driver.Value{name})
		}
		return metadataResult(1, rows...), nil
	case "SHOW WARNINGS LIMIT 33":
		return metadataResult(3), nil
	}
	if engine == "mysql" {
		switch {
		case strings.Contains(query, "FROM information_schema.VIEWS"):
			if d.denyIdentity {
				return nil, errors.New("identity view unavailable")
			}
			return metadataResult(4, []driver.Value{slot.MySQLIdentity.Definer, "DEFINER", "NO", "fixture definition"}), nil
		case strings.HasSuffix(query, mysqlIdentityView(slot.Namespace)):
			if d.metadataLocked && c.builder {
				d.t.Fatal("cleanup projection attempted from the locked builder session")
			}
			rows := [][]driver.Value{{"", "99", true}}
			for table, id := range d.created {
				rows = append(rows, []driver.Value{table, id, false})
			}
			return metadataResult(3, rows...), nil
		case strings.Contains(query, "FROM information_schema.PARTITIONS"):
			if !strings.Contains(query, "JOIN information_schema.TABLES") || !strings.Contains(query, "t.ENGINE") {
				d.t.Fatal("engine proof must read the table catalog independently of the partition catalog")
			}
			if d.wrongStorage {
				return metadataResult(2, []driver.Value{int64(1), int64(0)}), nil
			}
			if d.partitioned {
				return metadataResult(2, []driver.Value{int64(2), int64(0)}), nil
			}
			return metadataResult(2, []driver.Value{int64(1), int64(1)}), nil
		}
	}
	if strings.Contains(query, "pg_catalog.pg_locks") || strings.Contains(query, "APPLOCK_MODE") || strings.Contains(query, "IS_USED_LOCK") {
		return metadataResult(1, []driver.Value{d.lock && !d.lockLost}), nil
	}
	meta := map[string]catalogQueries{"postgres": postgresCatalogQueries, "mssql": mssqlCatalogQueries, "mysql": mysqlCatalogQueries}[engine]
	switch query {
	case meta.environment:
		v := []driver.Value{slot.Version}
		for _, n := range meta.settingNames {
			value := "fixture"
			if n == "foreign_key_checks" {
				value = "1"
			}
			if d.differentWriterSettings && !c.builder && n == meta.settingNames[0] {
				value += "_different"
			}
			v = append(v, value)
		}
		return metadataResult(len(v), v), nil
	case meta.tables:
		var rows [][]driver.Value
		for _, tab := range d.catalog.Tables {
			if d.created[tab.Name] != "" {
				rows = append(rows, []driver.Value{tab.Name})
			}
		}
		return metadataResult(1, rows...), nil
	case meta.columns, meta.objects, meta.blockers:
		tab, _ := d.catalog.table(args[1].Value.(string))
		return d.metadataRows(meta, query, tab)
	}
	if c.builder && (strings.Contains(query, "c.oid::text FROM pg_catalog.pg_class") ||
		strings.Contains(query, "TABLE_NAME,':'") || strings.Contains(query, "varchar(24),t.object_id")) {
		id, ok := d.created[args[1].Value.(string)]
		if !ok {
			return metadataResult(1), nil
		}
		return metadataResult(1, []driver.Value{id}), nil
	}
	if !c.builder && strings.HasPrefix(query, "SELECT ") {
		for _, tab := range d.catalog.Tables {
			if strings.Contains(query, "FROM "+dialectFor(engine).QualifyTable(slot.Namespace, tab.Name)) {
				return metadataResult(len(tab.Columns), d.rows[tab.Name]...), nil
			}
		}
	}
	d.t.Fatalf("unexpected scratch query: %s", query)
	return nil, errors.New("unexpected fake query")
}

func (d *fakeScratchDB) metadataRows(q catalogQueries, query string, tab Table) (driver.Rows, error) {
	switch query {
	case q.blockers:
		return metadataResult(2), nil
	case q.columns:
		var rows [][]driver.Value
		for _, col := range tab.ColumnFacts {
			var def, mode, seed, inc, min, max, cache any
			if col.HasDefault {
				def = col.Default
			}
			if id := col.Identity; id != nil {
				mode, seed, inc, min, max, cache = id.Mode, id.Seed, id.Increment, id.Min, id.Max, id.Cache
				if d.explicitOK {
					mode = "by_default"
				}
			}
			rows = append(rows, []driver.Value{col.Name, int64(col.Ordinal), col.NativeType, nil, *col.Precision, *col.Scale, nil, col.Nullable,
				col.Unsigned, def, "", "", false, mode, seed, inc, min, max, cache, false, col.OnUpdateClock})
		}
		return metadataResult(21, rows...), nil
	case q.objects:
		var rows [][]driver.Value
		for _, obj := range tab.Objects {
			for i, col := range obj.Columns {
				var ref string
				if i < len(obj.RefColumns) {
					ref = obj.RefColumns[i]
				}
				rows = append(rows, []driver.Value{obj.Name, string(obj.Kind), int64(i + 1), col, false, obj.RefSchema, obj.RefTable, ref,
					obj.OnUpdate, obj.OnDelete, obj.Definition, "", obj.Enabled, obj.Trusted, obj.Deferrable})
			}
		}
		return metadataResult(15, rows...), nil
	}
	return nil, fmt.Errorf("unexpected metadata query")
}

type scratchFixtureCatalog struct{ c Catalog }

func (r scratchFixtureCatalog) ReadCatalog(context.Context) (Catalog, error) { return r.c, nil }

type scratchFixtureModel func(ModelRequest) (string, error)

func (m scratchFixtureModel) Generate(_ context.Context, r ModelRequest) (ModelResponse, error) {
	out, err := m(r)
	return ModelResponse{Content: out}, err
}

func TestNativeScratchRoutesEndToEnd(t *testing.T) {
	factory, source, target, _ := scratchFixture(t, "mssql", "postgres", true)
	pair, err := factory.attest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	catalog := syntheticRoutes("mssql", "carrier", true)
	pgAlways := strings.Replace(postgresRoutes, "BY DEFAULT", "ALWAYS", 1)
	count := 0
	result, err := Plan(t.Context(), Request{RunID: "routes_native", SourceEngine: "mssql", TargetEngine: "postgres",
		TargetProfile: EngineProfile{Engine: "postgres", Version: "16.5"},
		Scope:         Scope{Required: []Operation{Insert}}, MaxAttempts: 2,
		Preflight: &Preflight{Translator: ProviderRoute{Model: "synthetic", Endpoint: "http://127.0.0.1:1234"},
			TestAuthor:    ProviderRoute{Model: "synthetic", Endpoint: "http://127.0.0.1:1234"},
			SourceScratch: pair.Source, TargetScratch: pair.Target}},
		Dependencies{Source: scratchFixtureCatalog{catalog}, Artifacts: &MemoryArtifacts{}, Scratch: factory,
			TestAuthor: scratchFixtureModel(func(ModelRequest) (string, error) { return nativeRoutesCases, nil }),
			Translator: scratchFixtureModel(func(r ModelRequest) (string, error) {
				count++
				if count == 1 {
					return postgresRoutes, nil
				}
				// Identity mode is not compared across engines (owner
				// decision, phase 5), so the BY DEFAULT candidate passes the
				// structure check and the explicit-id insert case alone
				// proves the difference: the source refuses routeid 100.
				if r.Correction == nil || r.Correction.Verdict != InvalidWrite || r.Correction.Action.Values["routeid"].Text != "100" {
					t.Fatalf("correction lacks independent identity evidence: %+v", r.Correction)
				}
				return pgAlways, nil
			})})
	r := result.Bundle.Report
	if err != nil || r.Outcome != VerifiedForSuite || count != 2 || r.Selected == nil || *r.Selected != 1 ||
		r.Attempts[0].Build.Fidelity != FidelityPass ||
		!slices.Equal(r.Untested, []Operation{Update, Delete}) ||
		len(source.created) != 0 || len(target.created) != 0 || source.lock || target.lock {
		t.Fatalf("native scratch fixture failed: %+v, %v", r, err)
	}
	if !slices.Contains(target.ddl, strings.SplitN(postgresRoutes, ";\n", 2)[0]+";") ||
		!slices.Contains(target.ddl, strings.SplitN(pgAlways, ";\n", 2)[0]+";") {
		t.Fatal("candidate execution did not preserve exact statement bytes")
	}
	for _, args := range target.args {
		for _, a := range args {
			if a.Value != int64(41) {
				t.Fatalf("generated reference was not bound as the actual native int64: %v", a)
			}
		}
	}
}

const nativeRoutesCases = `{"cases":[
 {"id":"explicit_id","steps":[{"op":"insert","table":"route","values":{"routeid":100}}]},
 {"id":"ordinary_child","steps":[{"op":"insert","table":"route","values":{}},
    {"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"stopno":1,"cost":12.345}}]},
 {"id":"orphan","steps":[{"op":"insert","table":"stop","values":{"routeid":999,"stopno":1}}]}
]}`

func TestPostgresScratchNonRelationInventory(t *testing.T) {
	for _, catalog := range []string{"pg_proc", "pg_operator", "pg_type"} {
		t.Run(catalog, func(t *testing.T) {
			f, _, target, _ := scratchFixture(t, "mssql", "postgres", true)
			query := scratchDialectSQL(target.trust)
			if query.setup[0] != `SET search_path TO "scratchwest"` {
				t.Fatal("pg_catalog should be searched implicitly before the scratch namespace")
			}
			if !strings.Contains(query.inventory, "pg_catalog."+catalog) {
				t.Fatal("slot inventory misses non-relation object")
			}
			target.forcedInventory = []string{"leftover"}
			if s, err := f.lease(t.Context(), f.target); err == nil || s != nil || len(target.ddl) != 0 || !f.target.quarantined {
				t.Fatal("unexpected object did not quarantine slot before execution")
			}
		})
	}
}

func TestNativeScratchRejectsUnsafeLeaseAndSurvivesCancellation(t *testing.T) {
	f, _, last, _ := scratchFixture(t, "mssql", "postgres", true)
	catalog := syntheticRoutes("mssql", "carrier", true)
	names, err := FreezeNames(catalog, EngineProfile{Engine: "postgres", Version: "16.5"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	req := ScratchRequest{Side: TargetSide, Engine: "postgres", SourceCatalog: catalog, Names: names, Script: postgresRoutes}
	for _, failure := range []func(bool){func(v bool) { last.badMarker = v }, func(v bool) { last.broadGrants = v }, func(v bool) { last.switchIdentity = v }} {
		failure(true)
		if session, _, err := f.Open(t.Context(), req); err == nil || session != nil || len(last.ddl) != 0 {
			t.Fatal("unverified slot reached candidate execution")
		}
		failure(false)
	}
	last.differentWriterSettings = true
	if _, _, err := f.Open(t.Context(), req); err == nil || len(last.ddl) != 0 {
		t.Fatal("different test session settings reached candidate execution")
	}
	last.differentWriterSettings = false
	req.Script = postgresRoutes + " TRUNCATE TABLE route;"
	if _, _, err := f.Open(t.Context(), req); err == nil || len(last.ddl) != 0 {
		t.Fatal("invalid trailing SQL reached candidate execution")
	}
	req.Script = postgresRoutes
	last.forcedInventory = []string{"unrelated"}
	if _, _, err := f.Open(t.Context(), req); err == nil || len(last.ddl) != 0 {
		t.Fatal("occupied namespace reached candidate execution")
	}
	last.forcedInventory = nil
	if _, _, err := f.Open(t.Context(), req); err == nil {
		t.Fatal("unconfirmed slot did not stay quarantined")
	}

	f, _, last, _ = scratchFixture(t, "mssql", "postgres", true)
	session, _, err := f.Open(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	cases, _ := decodeProposal(nativeRoutesCases)
	caseToRun := cases[1]
	srcMap, _ := FreezeNames(catalog, EngineProfile{Engine: "mssql", Version: "16.0.1000"}, nil)
	actions, err := CompileCase(caseToRun, catalog, srcMap, names, []Operation{Insert})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.Open(t.Context(), req); err == nil {
		t.Fatal("concurrent lease was admitted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	last.cancelOnWrite = cancel
	_, err = session.Observe(ctx, FrozenCase{Case: caseToRun, Digest: jsonDigest(caseToRun.Steps), Actions: actions})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("test action was not cancelled: %v", err)
	}
	if err := session.Close(ctx); err != nil || last.lock || len(last.created) != 0 {
		t.Fatal("cancelled case could not clean up its own objects")
	}
	last.cancelOnWrite = nil
	session, _, err = f.Open(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	last.failDrop = true
	if err := session.Close(t.Context()); err == nil {
		t.Fatal("cleanup failure did not block success")
	}
	last.failDrop = false
	if _, _, err := f.Open(t.Context(), req); err == nil {
		t.Fatal("failed cleanup did not quarantine")
	}
}

func TestNativeScratchTransportAndMySQLGrantBounds(t *testing.T) {
	_, _, _, config := scratchFixture(t, "mssql", "postgres", true)
	if _, err := NewNativeScratch(NativeScratchOptions{}); err == nil {
		t.Fatal("native factory accepted missing independent trust")
	}
	const account = " TO `fixture`@`localhost`"
	common := []string{"GRANT USAGE ON *.*" + account,
		"GRANT SELECT ON `smtguard`.`lab_slot`" + account,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON `scratchwest`.*" + account}
	projection := " ON `smtguard`.`identityscratchwest`"
	allowed := append(slices.Clone(common), "GRANT SELECT, SHOW VIEW"+projection+account)
	if !allowedMySQLGrants(allowed, "scratchwest", false) ||
		!allowedMySQLGrants(append(slices.Clone(common), "GRANT SHOW VIEW"+projection+account, "GRANT SELECT"+projection+account), "scratchwest", false) {
		t.Fatal("confined MySQL view grants rejected")
	}
	for _, grant := range []string{"GRANT SELECT" + projection + account, "GRANT SHOW VIEW" + projection + account, "GRANT SHOW VIEW ON `smtguard`.*" + account} {
		if allowedMySQLGrants(append(slices.Clone(common), grant), "scratchwest", false) {
			t.Fatalf("missing or overbroad definition access was granted: %s", grant)
		}
	}
	for _, extra := range []string{
		"GRANT PROCESS ON *.*" + account,
		"GRANT INSERT ON `otherdb`.*" + account,
		"GRANT SHOW VIEW" + projection + account + " WITH GRANT OPTION",
		"GRANT UPDATE" + projection + account,
		"GRANT `dba`@`localhost`" + account,
	} {
		if allowedMySQLGrants(append(slices.Clone(allowed), extra), "scratchwest", false) {
			t.Fatalf("excess privileges accepted: %s", extra)
		}
	}
	builder := slices.Clone(allowed)
	builder[2] = "GRANT SELECT, CREATE, DROP, REFERENCES, LOCK TABLES ON `scratchwest`.*" + account
	if allowedMySQLGrants(builder, "scratchwest", true) {
		t.Fatal("builder without INDEX was accepted; the attested role is exact")
	}
	builder[2] = "GRANT SELECT, CREATE, DROP, REFERENCES, INDEX, LOCK TABLES ON `scratchwest`.*" + account
	if !allowedMySQLGrants(builder, "scratchwest", true) ||
		allowedMySQLGrants(builder, "scratchwest", false) ||
		allowedMySQLGrants(append(builder, "GRANT ALTER ON `scratchwest`.*"+account), "scratchwest", true) {
		t.Fatal("builder was rejected, gained unneeded ALTER, or could be used as a writer")
	}
	config.Protected = []scratchResource{config.Source.Resource}
	if err := validateScratchConfig(config); err == nil {
		t.Fatal("protected deployment identity admitted")
	}
}

func TestScratchNativeSameReverseAndMySQLPairs(t *testing.T) {
	for _, tt := range []struct {
		source, target string
		identity       bool
	}{
		{"postgres", "postgres", true}, {"postgres", "mssql", true},
	} {
		t.Run(tt.source+"_"+tt.target, func(t *testing.T) {
			factory, a, b, _ := scratchFixture(t, tt.source, tt.target, tt.identity)
			catalog := syntheticRoutes(tt.source, "orig", tt.identity)
			version := fixtureVersion(tt.target)
			destinationCatalog := syntheticRoutes(tt.target, "scratchwest", tt.identity)
			destinationNames, err := FreezeNames(destinationCatalog, EngineProfile{Engine: tt.target, Version: version}, nil)
			if err != nil {
				t.Fatal(err)
			}
			targetDDL, err := renderSourceCopy(destinationCatalog, destinationNames)
			if err != nil {
				t.Fatal(err)
			}
			req := Request{RunID: "pair", SourceEngine: tt.source, TargetEngine: tt.target, TargetProfile: EngineProfile{Engine: tt.target, Version: version},
				Scope: Scope{Required: []Operation{Insert}}, MaxAttempts: 1}
			probes := nativeRoutesCases
			if tt.target == "mysql" {
				req.TargetOverrides = []NameBinding{
					{Kind: "constraint", Table: "route", Logical: "pk_route", Physical: "PRIMARY"},
					{Kind: "constraint", Table: "stop", Logical: "pk_stop", Physical: "PRIMARY"},
				}
				probes = `{"cases":[{"id":"paired_bound_and_literal","steps":[{"op":"insert","table":"route","values":{"routeid":{"bind":"int64","value":"41"}}},
					{"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"stopno":1,"cost":12.345}}]}]}`
			}
			result, err := Plan(t.Context(), req, Dependencies{Source: scratchFixtureCatalog{catalog}, Scratch: factory, Artifacts: &MemoryArtifacts{},
				TestAuthor: scratchFixtureModel(func(ModelRequest) (string, error) { return probes, nil }),
				Translator: scratchFixtureModel(func(ModelRequest) (string, error) { return targetDDL, nil }),
			})
			if err != nil || result.Bundle.Report.Outcome != VerifiedForSuite || len(a.created) > 0 || len(b.created) > 0 || a.lock || b.lock {
				t.Fatalf("pair did not verify: report=%+v, err=%v", result.Bundle.Report, err)
			}
		})
	}
}

func TestScratchPreservesFractionalLiteralDifference(t *testing.T) {
	factory, source, target, _ := scratchFixture(t, "mssql", "postgres", true)
	catalog := syntheticRoutes("mssql", "carrier", true)
	script := strings.Replace(postgresRoutes, "BY DEFAULT", "ALWAYS", 1)
	probes := strings.Replace(nativeRoutesCases, `"stopno":1,"cost":12.345`, `"stopno":2.75,"cost":12.345`, 1)
	result, err := Plan(t.Context(), Request{RunID: "literal_difference", SourceEngine: "mssql", TargetEngine: "postgres",
		TargetProfile: EngineProfile{Engine: "postgres", Version: "16.5"}, Scope: Scope{Required: []Operation{Insert}}, MaxAttempts: 1},
		Dependencies{Source: scratchFixtureCatalog{catalog}, Scratch: factory, Artifacts: &MemoryArtifacts{},
			TestAuthor: scratchFixtureModel(func(ModelRequest) (string, error) { return probes, nil }),
			Translator: scratchFixtureModel(func(ModelRequest) (string, error) { return script, nil }),
		})
	r := result.Bundle.Report
	if err != nil || r.Outcome != Differences || r.Selected == nil {
		t.Fatalf("native difference was not retained: %s %v", r.Outcome, err)
	}
	c := r.Attempts[*r.Selected].Cases[1]
	if c.Verdict != EffectMismatch || c.Step != 2 ||
		result.Bundle.Source[1].First[1].Tables[1].Rows[0]["stopno"].Text != "2" ||
		c.Target[1].Tables[1].Rows[0]["stopno"].Text != "3" ||
		len(source.created) > 0 || len(target.created) > 0 {
		t.Fatalf("native observations or cleanup lost: %+v", c)
	}
}

func TestMySQLScratchCleanupLocksAndAttestation(t *testing.T) {
	for _, scenario := range []string{"success", "replacement", "deny_before_ddl", "deny_at_cleanup", "partitioned", "non_innodb", "lock_timeout"} {
		t.Run(scenario, func(t *testing.T) {
			factory, _, target, config := scratchFixture(t, "postgres", "mysql", false)
			if scenario == "deny_before_ddl" {
				target.denyIdentity = true
			}
			catalog := syntheticRoutes("mysql", "scratchwest", false)
			names, err := FreezeNames(catalog, EngineProfile{Engine: "mysql", Version: config.Target.Version}, nil)
			if err != nil {
				t.Fatal(err)
			}
			script, err := renderSourceCopy(catalog, names)
			if err != nil {
				t.Fatal(err)
			}
			session, build, err := factory.Open(t.Context(), ScratchRequest{Side: TargetSide, Engine: "mysql", Script: script, SourceCatalog: catalog, Names: names})
			if scenario == "deny_before_ddl" {
				if err == nil || len(target.ddl) != 0 {
					t.Fatal("denied projection permitted DDL")
				}
				return
			}
			if err != nil || build.Fidelity != FidelityPass {
				t.Fatalf("scratch build failed: %+v / %v", build, err)
			}
			target.replaceWhenLocked = scenario == "replacement"
			target.denyIdentity = scenario == "deny_at_cleanup"
			target.partitioned = scenario == "partitioned"
			target.wrongStorage = scenario == "non_innodb"
			target.failMetadataLock = scenario == "lock_timeout"
			err = session.Close(t.Context())
			if target.metadataLocked {
				t.Fatal("metadata lock leaked")
			}
			if scenario == "success" {
				if err != nil || len(target.created) != 0 || len(target.ddl) != 4 ||
					!strings.Contains(target.ddl[2], ".`stop`") || !strings.Contains(target.ddl[3], ".`route`") {
					t.Fatalf("cleanup did not remove the locked child before its parent: %v / %v", target.ddl, err)
				}
			} else if err == nil || len(target.created) != 2 || len(target.ddl) != 2 || !factory.target.quarantined {
				t.Fatalf("uncertain cleanup touched a table or failed to quarantine: %v / %v", target.ddl, err)
			}
		})
	}
}

func TestMySQLRedactedForeignKeyRequiresUniqueStructuralAttribution(t *testing.T) {
	catalog := matrixCatalog("mysql", "scratchwest", false)
	names, err := FreezeNames(catalog, catalog.Profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	session := nativeScratchSession{names: names, readbackCatalog: catalog}
	orphan, ok := classifyScratchError("mysql", &gomysql.MySQLError{Number: 1216, SQLState: [5]byte{'2', '3', '0', '0', '0'}})
	if !ok {
		t.Fatal("restricted writer FK code was not recognized")
	}
	if _, known := classifyScratchError("mysql", &gomysql.MySQLError{Number: 1216, SQLState: [5]byte{'4', '2', '0', '0', '0'}}); known {
		t.Fatal("unrelated SQLSTATE was accepted as a constraint rejection")
	}
	reference := Reason{RejectForeignKey, "stop", "fk_stop_routeid"}
	insert, remove := Action{Op: Insert, Table: "stop"}, Action{Op: Delete, Table: "route"}
	if got := session.logicalReason(insert, orphan); got == nil || *got != reference {
		t.Fatalf("sole outgoing constraint was not attributed: %v", got)
	}
	if got := session.logicalReason(Action{Op: Update, Table: "stop"}, orphan); got != nil {
		t.Fatal("an update with potential cascade effects was attributed")
	}
	parent, ok := classifyScratchError("mysql", &gomysql.MySQLError{Number: 1217, SQLState: [5]byte{'2', '3', '0', '0', '0'}})
	if !ok || session.logicalReason(remove, parent) != nil {
		t.Fatal("a cascading delete was attributed to its first foreign key")
	}
	for i, key := range catalog.Tables[1].Objects {
		if key.Kind == ForeignObject {
			catalog.Tables[1].Objects[i].OnDelete = "NO ACTION"
			break
		}
	}
	if got := session.logicalReason(remove, parent); got == nil || *got != reference {
		t.Fatalf("sole restrictive incoming constraint was not attributed: %v", got)
	}
	for _, key := range catalog.Tables[1].Objects {
		if key.Kind == ForeignObject {
			key.Name = "other_foreign_key"
			catalog.Tables[1].Objects = append(catalog.Tables[1].Objects, key)
			break
		}
	}
	session.readbackCatalog = catalog
	session.names, err = FreezeNames(catalog, catalog.Profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	if session.logicalReason(insert, orphan) != nil || session.logicalReason(remove, parent) != nil {
		t.Fatal("multiple possible foreign keys were attributed")
	}
}

func TestMySQLRedactedUpdateRequiresOneDirectLeafKey(t *testing.T) {
	catalog := matrixCatalog("mysql", "scratchwest", false)
	key := CatalogObject{}
	for _, o := range catalog.Tables[1].Objects {
		if o.Kind == ForeignObject {
			key = o
		}
	}
	if len(key.Columns) != 2 {
		t.Fatal("missing composite key fixture")
	}
	names, err := FreezeNames(catalog, catalog.Profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	session := nativeScratchSession{names: names, readbackCatalog: catalog}
	val := Value{Kind: Number, Text: "2"}
	update := Action{Op: Update, Table: "stop", Where: map[string]Value{"stopno": val}}
	for _, column := range []string{"routeactive", "routeid", "stopno", "cost"} {
		update.Values = map[string]Value{column: val}
		got := session.mySQLRestrictedForeignKey(update, "1216")
		want := column == "routeactive" || column == "routeid"
		if (got != nil) != want || got != nil && *got != (Reason{RejectForeignKey, "stop", "fk_stop_routeid"}) {
			t.Fatalf("unexpected attribution for %s: %+v", column, got)
		}
	}
	update.Values = map[string]Value{"routeid": val}
	if session.mySQLRestrictedForeignKey(update, "1217") != nil {
		t.Fatal("attributed a parent failure to a child")
	}
	for _, scenario := range []string{"incoming", "self", "second_outgoing", "untrusted", "gap"} {
		c := cloneCatalog(catalog)
		other := key
		other.Name = "other"
		switch scenario {
		case "incoming":
			other.RefTable = "stop"
			c.Tables[0].Objects = append(c.Tables[0].Objects, other)
		case "self":
			other.RefTable = "stop"
			c.Tables[1].Objects = append(c.Tables[1].Objects, other)
		case "second_outgoing":
			c.Tables[1].Objects = append(c.Tables[1].Objects, other)
		case "untrusted":
			for j, obj := range c.Tables[1].Objects {
				if obj.Kind == ForeignObject {
					c.Tables[1].Objects[j].Trusted = false
				}
			}
		case "gap":
			c.Gaps = []CatalogGap{{Table: "stop"}}
		}
		session.readbackCatalog = c
		if session.mySQLRestrictedForeignKey(update, "1216") != nil {
			t.Fatalf("attributed ambiguous update with %s", scenario)
		}
	}
}

// A session whose default schema is not the leased namespace would resolve
// the program's unqualified names somewhere else. Attestation must refuse
// it on every engine before any statement runs, while the namespace's own
// id still matches.
func TestNativeScratchRefusesWrongDefaultSchema(t *testing.T) {
	for _, target := range []string{"mssql", "mysql", "postgres"} {
		t.Run(target, func(t *testing.T) {
			factory, source, last, _ := scratchFixture(t, "postgres", target, false)
			if _, err := factory.attest(t.Context()); err != nil {
				t.Fatalf("baseline attestation: %v", err)
			}
			last.wrongDefaultSchema = true
			if _, err := factory.attest(t.Context()); err == nil {
				t.Fatal("a session whose default schema differs from the namespace was attested")
			}
			if len(last.ddl) != 0 || len(source.ddl) != 0 {
				t.Fatalf("statements ran before attestation: %v %v", source.ddl, last.ddl)
			}
		})
	}
}
