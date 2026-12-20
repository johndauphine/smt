//go:build smt_scratch_integration

package migration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

// The isolated lab test is deliberately separate from ordinary Plan. A full
// CRM capture requires a pinned source or a completely parsed candidate,
// independent inventory, pinned TLS connections and a fresh durable lease.
type crmCapture struct {
	Engine, Version                                                  string
	Tables                                                           []Table
	Features                                                         []CatalogGap
	Columns, ForeignKeys, Checks, PrimaryKeys, Generated, Identities int
	AutoUpdates, ExpressionDefaults                                  []string
}
type crmLab struct {
	options NativeScratchOptions
	cell    QualificationCell
	plan    crmPlan
}

func crmRun(t *testing.T, operation func(*testing.T, crmLab, string)) {
	t.Helper()
	out := os.Getenv("SMT_AI_FULL_CRM_RESULTS")
	if out == "" {
		t.Skip("requires explicit full CRM output")
	}
	if os.Getenv("SMT_AI_FULL_CRM_INPUT") == "" || os.Getenv("SMT_AI_SCRATCH_ACCEPTANCE_MANIFEST") == "" {
		t.Fatal("explicit CRM run requires the input and scratch manifests")
	}
	if !filepath.IsAbs(out) || os.Mkdir(out, 0700) != nil {
		t.Fatal("need a new private directory")
	}
	entries := scratchAcceptanceEntries(t)
	crmPlans(t, func(t *testing.T, c QualificationCell, plan crmPlan) {
		opts := entries[[2]string{c.Source, c.Target}]
		j, err := NewFileLeaseJournal(opts.JournalDir)
		if err != nil {
			t.Fatal(err)
		}
		opts.Options.Journal = j
		operation(t, crmLab{opts.Options, c, plan}, filepath.Join(out, c.Source+"_to_"+c.Target))
	})
}

func crmDBError(err error) string {
	var my *gomysql.MySQLError
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return "postgres " + pg.Code
	}
	if errors.As(err, &my) {
		return fmt.Sprintf("mysql %d", my.Number)
	}
	if number, _, ok := mssqlError(err); ok {
		return fmt.Sprintf("mssql %d", number)
	}
	return "unknown or transport error"
}

// Only this bounded error type can trigger a translation retry. An uncertain
// execution, attestation failure or failed cleanup never reaches a model.
type crmFinding struct {
	stage         Stage
	issue, detail string
}

func (f *crmFinding) Error() string { return f.issue + ": " + f.detail }

func (l crmLab) capture(ctx context.Context, target bool, observe func(*nativeScratchSession, crmCapture) error) (out crmCapture, err error) {
	f, err := NewNativeScratch(l.options)
	if err != nil {
		return out, err
	}
	pair, err := f.Attest(ctx)
	if err != nil {
		return out, err
	}
	if !f.checkAttestedPair(pair) {
		return out, fmt.Errorf("lab pair attestation failed")
	}
	slot, script, program := f.runner.source, l.plan.source, l.plan.spec.source
	if target {
		slot, script, program = f.runner.target, l.plan.script, l.plan.program
		checked, err := parseFullCRM(l.cell.Target, script, l.plan.spec)
		if err != nil || jsonDigest(checked.spans) != jsonDigest(program.spans) {
			return out, fmt.Errorf("candidate policy changed")
		}
		program = checked
	} else if sha(script) != crmFixturePins[l.cell.Source] {
		return out, fmt.Errorf("source pin changed")
	}
	s, err := f.runner.lease(ctx, slot)
	if err != nil {
		return out, err
	}
	defer func() {
		if closeErr := s.Close(ctx); closeErr != nil {
			// Cleanup failure takes precedence even over a correctable rejection.
			err = fmt.Errorf("unconfirmed CRM cleanup: %w", closeErr)
		}
	}()
	s.program = program
	if err := crmSessions(ctx, s); err != nil {
		return out, err
	}
	for i, span := range program.spans {
		table := program.createAt[i]
		if err := s.executeDDL(ctx, script[span.Start:span.End]); err != nil {
			if ctx.Err() != nil || schemaRejectionCode(slot.trust.Resource.Engine, err) == "" {
				s.uncertain = true
				return out, fmt.Errorf("unconfirmed statement %d at %d (%s)", i+1, span.Start, crmDBError(err))
			}
			return out, &crmFinding{StageBuild, "statement_rejected", fmt.Sprintf("statement %d at offset %d failed (%s)", i+1, span.Start, crmDBError(err))}
		}
		if table == "" {
			// The index lifetime is tied to its table.
			continue
		}
		id, err := s.tableIdentity(ctx, table)
		if err != nil {
			s.uncertain = true
			return out, err
		}
		s.created[table] = id
	}
	readCtx, cancel := s.operationContext(ctx)
	defer cancel()
	out, err = crmInspect(readCtx, s, l.plan.spec)
	if err != nil {
		return out, err
	}
	if !target && l.cell.Source == "mysql" && len(out.AutoUpdates) != 5 {
		return out, fmt.Errorf("source auto-update metadata missing")
	}
	if observe == nil {
		return out, nil
	}
	if !s.holdsLock(readCtx) {
		return out, fmt.Errorf("lease lost before writes")
	}
	if _, err := verifyScratchIdentity(readCtx, s.writer.Conn, slot.trust, false, true, s.denied); err != nil {
		return out, err
	}
	if err := verifyScratchPrivileges(readCtx, s.writer.Conn, slot.trust, false); err != nil {
		return out, err
	}
	return out, observe(s, out)
}

// Verify both connections before creating tables. In particular the
// writer owns the MySQL identity sequence settings and warning buffer
// used during the scenario, independently of the builder.
func crmSessions(ctx context.Context, s *nativeScratchSession) error {
	ctx, cancel := s.operationContext(ctx)
	defer cancel()
	var query string
	switch s.slot.trust.Resource.Engine {
	case "mysql":
		query = `SELECT @@session.auto_increment_increment=1 AND @@session.auto_increment_offset=1
        AND @@session.time_zone IN ('+00:00','UTC') AND @@session.sql_notes=1
        AND @@session.max_error_count>=2
        AND (FIND_IN_SET('STRICT_TRANS_TABLES',@@session.sql_mode)>0
          OR FIND_IN_SET('STRICT_ALL_TABLES',@@session.sql_mode)>0)`
	case "postgres":
		query = "SELECT pg_catalog.current_setting('TimeZone') IN ('UTC','Etc/UTC')"
	case "mssql":
		query = "SELECT CONVERT(bit,CASE WHEN DATEPART(TZOFFSET,SYSDATETIMEOFFSET())=0 AND SESSIONPROPERTY('ANSI_WARNINGS')=1 THEN 1 ELSE 0 END)"
	default:
		return fmt.Errorf("unsupported CRM session")
	}
	for _, conn := range []*pinnedScratch{s.builder, s.writer} {
		var valid bool
		if err := conn.QueryRowContext(ctx, query).Scan(&valid); err != nil || !valid {
			return fmt.Errorf("unverified %s CRM session settings", s.slot.trust.Resource.Engine)
		}
	}
	return nil
}

func crmInspect(ctx context.Context, s *nativeScratchSession, spec crmSpec) (crmCapture, error) {
	slot := s.slot.trust
	r := crmCapture{Engine: slot.Resource.Engine, Version: slot.Version}
	reader := NativeCatalog{Query: s.builder.Conn, Engine: r.Engine, VisibilityAttested: true}
	names, err := reader.TableNames(ctx, slot.Namespace)
	if err != nil || len(names) != 15 {
		return r, fmt.Errorf("expected 15 built CRM tables")
	}
	for i, name := range s.program.order {
		if !slices.Contains(names, name) {
			return r, fmt.Errorf("table %q missing", name)
		}
		raw, gaps, err := reader.Table(ctx, slot.Namespace, name)
		if err != nil {
			return r, fmt.Errorf("readback %s: %s", name, crmDBError(err))
		}
		table := normalizeTable(raw)
		if !slices.Equal(table.Columns, spec.tables[i].columns) {
			return r, fmt.Errorf("readback column binding changed for %s", name)
		}
		r.Tables = append(r.Tables, table)
		r.Features = append(r.Features, gaps...)
		r.Columns += len(table.Columns)
		for _, col := range table.ColumnFacts {
			if col.Identity != nil {
				r.Identities++
			}
			if col.Computed != "" {
				r.Generated++
			}
		}
		for _, obj := range table.Objects {
			if !obj.Enabled || !obj.Trusted || obj.Deferrable || obj.Predicate != "" {
				return r, fmt.Errorf("unexpected state of %s.%s", name, obj.Name)
			}
			switch obj.Kind {
			case PrimaryObject:
				r.PrimaryKeys++
			case ForeignObject:
				if obj.RefSchema != slot.Namespace || !slices.Contains(names, obj.RefTable) {
					return r, fmt.Errorf("external reference")
				}
				r.ForeignKeys++
			case CheckObject:
				r.Checks++
			}
		}
	}
	if len(r.Features) != 0 {
		return r, fmt.Errorf("unsupported native table features")
	}
	if r.Engine == "mysql" {
		rows, err := s.builder.QueryContext(ctx, `SELECT TABLE_NAME,COLUMN_NAME,EXTRA,COLUMN_DEFAULT,QUOTE(COLUMN_DEFAULT)
			FROM information_schema.COLUMNS WHERE BINARY TABLE_SCHEMA=BINARY ?`, slot.Namespace)
		if err != nil {
			return r, fmt.Errorf("MySQL extra metadata unavailable")
		}
		defer rows.Close()
		extras := make(map[[2]string]crmMySQLExtra, r.Columns)
		for rows.Next() {
			var key [2]string
			var row crmMySQLExtra
			if err := rows.Scan(&key[0], &key[1], &row.extra, &row.raw, &row.quoted); err != nil {
				return r, err
			}
			if _, seen := extras[key]; seen || len(extras) >= r.Columns {
				return r, fmt.Errorf("unexpected MySQL column metadata")
			}
			extras[key] = row
		}
		if err := rows.Err(); err != nil {
			return r, err
		}
		if err := r.checkMySQLExtras(extras); err != nil {
			return r, err
		}
	}
	return r, nil
}

type crmMySQLExtra struct {
	extra  string
	raw    *string
	quoted string
}

// Reconcile the independent MySQL inventory with the native reader. An
// ordinary clock is a supported fact, so it must never consume a gap.
// The fixture comparator uses COLUMN_DEFAULT's raw literal plus the
// expression flag. Check the native reader's SQL quoting before recording it.
func (r *crmCapture) checkMySQLExtras(extras map[[2]string]crmMySQLExtra) error {
	for _, t := range r.Tables {
		for i := range t.ColumnFacts {
			c := &t.ColumnFacts[i]
			row, ok := extras[[2]string{t.Name, c.Name}]
			if !ok || c.HasDefault != (row.raw != nil) {
				return fmt.Errorf("missing or changed MySQL metadata on %s.%s", t.Name, c.Name)
			}
			key := strings.ToLower(t.Name) + "." + c.Name
			want := ""
			switch {
			case c.Identity != nil:
				want = "auto_increment"
			case c.Computed != "":
				want = "VIRTUAL GENERATED"
				if c.StoredComputed {
					want = "STORED GENERATED"
				}
			case c.OnUpdateClock:
				if !columnClockDefault("mysql", *c) || c.TimeScale == nil {
					return fmt.Errorf("unsupported MySQL update clock on %s", key)
				}
				want = "DEFAULT_GENERATED on update " + (typedShape{timeScale: *c.TimeScale}).currentTimestamp()
				r.AutoUpdates = append(r.AutoUpdates, key)
			case strings.EqualFold(row.extra, "DEFAULT_GENERATED") && c.HasDefault:
				want = "DEFAULT_GENERATED"
			}
			if !strings.EqualFold(row.extra, want) {
				return fmt.Errorf("unexpected MySQL column feature on %s", key)
			}
			if row.raw == nil {
				continue
			}
			expected := *row.raw
			if strings.HasPrefix(want, "DEFAULT_GENERATED") {
				r.ExpressionDefaults = append(r.ExpressionDefaults, key)
			} else if !slices.Contains([]string{"tinyint", "smallint", "mediumint", "int", "bigint", "decimal"}, crmBase(*c)) {
				expected = row.quoted
			}
			if c.Default != expected {
				return fmt.Errorf("inconsistent MySQL default on %s", key)
			}
			c.Default = *row.raw
		}
	}
	return nil
}

func TestFullCRMBuild(t *testing.T) {
	crmRun(t, func(t *testing.T, l crmLab, path string) {
		var src crmCapture
		for _, target := range []bool{false, true} {
			c, err := l.capture(t.Context(), target, nil)
			if err != nil {
				t.Fatal(err)
			}
			digest := fullSave(t, fmt.Sprintf("%s_%t.json", path, target), c)
			t.Logf("target=%t %s %s columns=%d PK=%d FK=%d checks=%d generated=%d identities=%d digest=%s", target, c.Engine, c.Version, c.Columns, c.PrimaryKeys, c.ForeignKeys, c.Checks, c.Generated, c.Identities, digest)
			if !target {
				src = c
			} else if err := crmShape(src, c); err != nil {
				t.Error(err)
			}
		}
	})
}
