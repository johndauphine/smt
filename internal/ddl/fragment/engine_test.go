package fragment

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	mysqldrv "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
	mssql "github.com/microsoft/go-mssqldb"

	"github.com/johndauphine/smt/internal/ddl/gaps"
)

// Differential tests against real engines. Each runs only when its DSN is
// set, so the hermetic suite skips them:
//
//	SMT_FRAGMENT_PG_DSN     postgres://user:pass@host:5432/db?sslmode=disable
//	SMT_FRAGMENT_MSSQL_DSN  sqlserver://user:pass@host:1433?database=db&encrypt=disable
//	SMT_FRAGMENT_MYSQL_DSN  user:pass@tcp(host:3306)/db
//
// The tests create only a session-scoped temporary table, so any scratch
// database will do. They check the grammar's promise: every accepted
// fragment prepares as exactly one expression returning one column, with
// no syntax error.
type engine struct {
	target string
	env    string
	driver string
	// table is the temporary table's DDL and name.
	create, table string
	// typeTable creates a temporary table with one column of a type gap's
	// type, and dropType drops it. Type gaps are column types, which
	// differ from CAST targets on MySQL, so they are tested as columns.
	typeTable, dropType string
	// syntax reports whether an engine error means the text was not a
	// well-formed expression of the right shape or arity, which the
	// grammar should have refused.
	syntax func(error) bool
}

var engines = []engine{
	{
		target: "postgres", env: "SMT_FRAGMENT_PG_DSN", driver: "pgx",
		create: `CREATE TEMP TABLE smt_fragment_t (amount numeric(10,2), qty integer,
			status varchar(20), created_at timestamp, flag boolean,
			"Mixed" varchar(20), "user" varchar(20), name varchar(50))`,
		table:     "smt_fragment_t",
		typeTable: "CREATE TEMP TABLE smt_fragment_ty (c %s)",
		dropType:  "DROP TABLE smt_fragment_ty",
		syntax: func(err error) bool {
			var pe *pgconn.PgError
			// 42601 syntax_error.
			return errors.As(err, &pe) && pe.Code == "42601"
		},
	},
	{
		target: "mssql", env: "SMT_FRAGMENT_MSSQL_DSN", driver: "sqlserver",
		create: `CREATE TABLE #smt_fragment_t (amount decimal(10,2), qty int,
			status varchar(20), created_at datetime2, flag bit,
			[Mixed] varchar(20), [user] varchar(20), name varchar(50))`,
		table:     "#smt_fragment_t",
		typeTable: "CREATE TABLE #smt_fragment_ty (c %s)",
		dropType:  "DROP TABLE #smt_fragment_ty",
		syntax: func(err error) bool {
			var me mssql.Error
			if !errors.As(err, &me) {
				return false
			}
			switch me.Number {
			case 102, 105, 156, 170: // incorrect syntax, unclosed quote
				return true
			case 174, 189: // wrong number of arguments
				return true
			case 4145: // non-boolean expression where a condition is expected
				return true
			}
			return false
		},
	},
	{
		target: "mysql", env: "SMT_FRAGMENT_MYSQL_DSN", driver: "mysql",
		create: "CREATE TEMPORARY TABLE smt_fragment_t (amount decimal(10,2), qty int, " +
			"status varchar(20), created_at datetime(6), flag boolean, " +
			"`Mixed` varchar(20), `user` varchar(20), name varchar(50))",
		table:     "smt_fragment_t",
		typeTable: "CREATE TEMPORARY TABLE smt_fragment_ty (c %s)",
		dropType:  "DROP TEMPORARY TABLE smt_fragment_ty",
		syntax: func(err error) bool {
			var me *mysqldrv.MySQLError
			// 1064 parse error; 1582/1583 wrong argument count.
			return errors.As(err, &me) && (me.Number == 1064 || me.Number == 1582 || me.Number == 1583)
		},
	},
}

// open connects one session and creates the temporary table in it.
func (e engine) open(t *testing.T) *sql.Conn {
	t.Helper()
	dsn := os.Getenv(e.env)
	if dsn == "" {
		t.Skipf("%s not set", e.env)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open(e.driver, dsn)
	if err != nil {
		t.Fatalf("open %s: %v", e.target, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("connect %s: %v", e.target, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.ExecContext(ctx, e.create); err != nil {
		t.Fatalf("create table on %s: %v", e.target, err)
	}
	return conn
}

// query wraps a fragment in the statement that evaluates it as its kind.
func (e engine) query(kind gaps.Kind, text string) string {
	switch kind {
	case gaps.Check, gaps.IndexFilter:
		return fmt.Sprintf("SELECT 1 FROM %s WHERE (%s)", e.table, text)
	default:
		return fmt.Sprintf("SELECT (%s) FROM %s", text, e.table)
	}
}

// run evaluates one fragment and reports the engine error, if any, after
// checking that a successful query returns exactly one column.
func (e engine) run(t *testing.T, conn *sql.Conn, kind gaps.Kind, text string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if kind == gaps.Type {
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(e.typeTable, text)); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, e.dropType)
		return err
	}
	rows, err := conn.QueryContext(ctx, e.query(kind, text))
	if err != nil {
		return err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	for rows.Next() {
		// The table is empty; draining only surfaces late errors.
		continue
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(cols) != 1 {
		t.Errorf("%s %s %q: %d columns, want 1", e.target, kind, text, len(cols))
	}
	return nil
}

// TestEngineAcceptedCases runs the fixed accepted corpus on each engine.
// Every case is written to type-check, so any error fails.
func TestEngineAcceptedCases(t *testing.T) {
	for _, e := range engines {
		t.Run(e.target, func(t *testing.T) {
			conn := e.open(t)
			for _, tc := range acceptedCases {
				if tc.target != e.target {
					continue
				}
				if err := e.run(t, conn, tc.kind, tc.text); err != nil {
					t.Errorf("%s %q: %v", tc.kind, tc.text, err)
				}
			}
		})
	}
}

// TestEngineGeneratedFragments runs grammar-generated fragments on each
// engine. A type error is the fragment's meaning, which the grammar does
// not judge; a syntax, arity or shape error is a grammar defect and fails.
func TestEngineGeneratedFragments(t *testing.T) {
	n := 3000
	if testing.Short() {
		n = 300
	}
	for _, e := range engines {
		t.Run(e.target, func(t *testing.T) {
			conn := e.open(t)
			g := newGenerator(e.target, 7)
			var failed, typed int
			for i := 0; i < n; i++ {
				kind, text := g.fragment()
				if err := Check(text, ctx(e.target, kind)); err != nil {
					t.Fatalf("generator produced a refused fragment %q: %v", text, err)
				}
				err := e.run(t, conn, kind, text)
				switch {
				case err == nil:
				case e.syntax(err):
					failed++
					t.Errorf("%s %q: engine rejected an accepted fragment: %v", kind, text, err)
				default:
					typed++
				}
			}
			t.Logf("%s: %d fragments, %d type errors, %d grammar defects", e.target, n, typed, failed)
		})
	}
}

// declarations returns every declaration the spec accepts at its argument
// bounds: no arguments where allowed, the lowest and highest first
// argument, the highest scale, and MAX.
func declarations(key string, s typeSpec) []string {
	words := strings.Fields(key)
	with := func(args string) string {
		head := strings.Join(words[:s.argPos], " ")
		tail := strings.Join(words[s.argPos:], " ")
		return strings.TrimSpace(head + "(" + args + ") " + tail)
	}
	var out []string
	if s.minArgs == 0 {
		out = append(out, key)
	}
	if s.maxArgs == 0 {
		return out
	}
	out = append(out, with(strconv.Itoa(s.firstMin)), with(strconv.Itoa(s.firstMax)))
	if s.maxArgs == 2 {
		out = append(out, with(fmt.Sprintf("%d, %d", s.firstMax, min(s.firstMax, s.secondMax))))
	}
	if s.allowMax {
		out = append(out, with("max"))
	}
	return out
}

// TestEngineTypeAllowlist declares every allowlisted type at its bounds on
// each engine, as a column type and, where the target has a separate CAST
// list, as a CAST target. MySQL's row-size limits depend on the character
// set, so its "column too big" and "row size" errors are tolerated at the
// upper bound; every other error fails.
func TestEngineTypeAllowlist(t *testing.T) {
	for _, e := range engines {
		t.Run(e.target, func(t *testing.T) {
			conn := e.open(t)
			d := dialects[e.target]
			for key, spec := range d.types {
				for _, decl := range declarations(key, spec) {
					if err := Check(decl, Context{Target: e.target, Kind: gaps.Type}); err != nil {
						t.Errorf("%q: grammar refused its own bound: %v", decl, err)
						continue
					}
					err := e.run(t, conn, gaps.Type, decl)
					var me *mysqldrv.MySQLError
					if errors.As(err, &me) && (me.Number == 1074 || me.Number == 1118) {
						continue
					}
					if err != nil {
						t.Errorf("type %q: %v", decl, err)
					}
				}
			}
			for key, spec := range d.castTypes {
				for _, decl := range declarations(key, spec) {
					text := "CAST(NULL AS " + decl + ")"
					if err := Check(text, ctx(e.target, gaps.Default)); err != nil {
						t.Errorf("%q: grammar refused its own bound: %v", text, err)
						continue
					}
					if err := e.run(t, conn, gaps.Default, text); err != nil {
						t.Errorf("cast %q: %v", decl, err)
					}
				}
			}
		})
	}
}

// calls returns calls of fn at its lowest, next and highest arity, with
// NULL arguments after any unit word.
func calls(name string, fn funcSpec) []string {
	if fn.precision {
		return []string{name + "()", name + "(6)"}
	}
	step := 1
	if fn.even {
		step = 2
	}
	arities := []int{fn.min, fn.max}
	if fn.min+step < fn.max {
		arities = append(arities, fn.min+step)
	}
	var out []string
	for _, n := range arities {
		var args []string
		for i := 0; i < n; i++ {
			if i == 0 && fn.unit != nil {
				args = append(args, "day")
				continue
			}
			args = append(args, "NULL")
		}
		out = append(out, name+"("+strings.Join(args, ", ")+")")
	}
	return out
}

// TestEngineFunctionAllowlist calls every allowlisted function at its
// arity bounds. NULL arguments can leave PostgreSQL unable to choose an
// overload, which is a type question; a missing function or a wrong
// argument count is a grammar defect and fails.
func TestEngineFunctionAllowlist(t *testing.T) {
	for _, e := range engines {
		t.Run(e.target, func(t *testing.T) {
			conn := e.open(t)
			for name, fn := range dialects[e.target].functions {
				for _, text := range calls(name, fn) {
					if err := Check(text, ctx(e.target, gaps.Default)); err != nil {
						t.Errorf("%q: grammar refused its own arity: %v", text, err)
						continue
					}
					err := e.run(t, conn, gaps.Default, text)
					var pe *pgconn.PgError
					switch {
					case err == nil:
					case errors.As(err, &pe) && pe.Code != "42883" && pe.Code != "42601":
					case e.target != "postgres" && !e.syntax(err) && !missingFunction(err):
					default:
						t.Errorf("%q: %v", text, err)
					}
				}
			}
		})
	}
}

// missingFunction reports SQL Server's and MySQL's "no such function".
func missingFunction(err error) bool {
	var me mssql.Error
	if errors.As(err, &me) {
		return me.Number == 195 // is not a recognized built-in function name
	}
	var my *mysqldrv.MySQLError
	return errors.As(err, &my) && (my.Number == 1305 || my.Number == 1630)
}

// keywordQueries read each engine's own keyword catalog: words it reserves
// in some way (true) and words it does not (false). SQL Server has no such
// catalog, so its list is the documented one and is not cross-checked.
var keywordQueries = map[string]string{
	"postgres": "SELECT upper(word), catcode <> 'U' FROM pg_get_keywords()",
	"mysql":    "SELECT WORD, RESERVED = 1 FROM information_schema.KEYWORDS",
}

// TestEngineReservedWords cross-checks the reserved lists with the engine:
// every keyword the engine reserves must be reserved by the grammar, and
// every keyword the grammar accepts as a bare column must work as one.
func TestEngineReservedWords(t *testing.T) {
	for _, e := range engines {
		query, ok := keywordQueries[e.target]
		if !ok {
			continue
		}
		t.Run(e.target, func(t *testing.T) {
			conn := e.open(t)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			rows, err := conn.QueryContext(ctx, query)
			if err != nil {
				t.Fatalf("read keywords: %v", err)
			}
			defer rows.Close()
			var bare []string
			for rows.Next() {
				var word string
				var engineReserved bool
				if err := rows.Scan(&word, &engineReserved); err != nil {
					t.Fatalf("scan keyword: %v", err)
				}
				ours := reserved[word] || dialects[e.target].reserved[word]
				switch {
				case engineReserved && !ours:
					t.Errorf("%s reserves %s; the grammar does not", e.target, word)
				case !engineReserved && !ours:
					bare = append(bare, word)
				}
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				t.Fatalf("read keywords: %v", err)
			}
			_ = rows.Close()

			// Each unreserved keyword the grammar would take as a column
			// must also work as a bare column reference on the engine.
			quote := func(w string) string {
				d := dialects[e.target]
				return string(d.quoteOpen) + w + string(d.quoteClose)
			}
			for _, word := range bare {
				name := word
				if e.target == "postgres" {
					name = strings.ToLower(word)
				}
				if Check(word, Context{Target: e.target, Kind: gaps.Computed, Columns: []string{name}}) != nil {
					continue // niladic words and the like are not columns
				}
				create := fmt.Sprintf("CREATE TEMPORARY TABLE smt_fragment_kw (%s int)", quote(name))
				if _, err := conn.ExecContext(ctx, create); err != nil {
					t.Fatalf("create keyword table for %s: %v", word, err)
				}
				if _, err := conn.ExecContext(ctx, fmt.Sprintf("SELECT %s FROM smt_fragment_kw", word)); err != nil {
					t.Errorf("%s: bare keyword %s accepted as a column but the engine refused it: %v", e.target, word, err)
				}
				if _, err := conn.ExecContext(ctx, "DROP TABLE smt_fragment_kw"); err != nil {
					t.Fatalf("drop keyword table: %v", err)
				}
			}
			t.Logf("%s: %d unreserved keywords checked as bare columns", e.target, len(bare))
		})
	}
}
