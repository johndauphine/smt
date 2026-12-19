package migration

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"regexp"
	"strconv"
	"strings"
)

// MySQLIdentityTrust pins an administrator-owned InnoDB identity projection.
// The definition and sentinel are recorded independently of the scratch users.
type MySQLIdentityTrust struct {
	Definer, DefinitionSHA256, SentinelID string
}

func (t MySQLIdentityTrust) valid() bool {
	return validText(t.Definer) && len(t.Definer) <= 288 && strings.Contains(t.Definer, "@") &&
		digestHex(t.DefinitionSHA256) && innodbID(t.SentinelID)
}

func innodbID(text string) bool {
	id, err := strconv.ParseUint(text, 10, 64)
	return err == nil && id > 0 && strconv.FormatUint(id, 10) == text
}

func mysqlIdentityView(namespace string) string {
	return "`smtguard`.`identity" + namespace + "`"
}

// Table names are quoted for DDL and compared by exact identity. They
// never enter the database-level GRANT pattern, where '_' is a wildcard.
var mysqlTableName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)

// A second restricted connection reads the independently attested projection
// while the builder holds real metadata locks for removal. No client needs PROCESS.
func readMySQLIdentities(ctx context.Context, conn *sql.Conn, slot scratchSlotTrust) (map[string]string, error) {
	const viewQuery = `SELECT DEFINER, SECURITY_TYPE, IS_UPDATABLE, VIEW_DEFINITION FROM information_schema.VIEWS
		WHERE BINARY TABLE_SCHEMA=BINARY 'smtguard' AND BINARY TABLE_NAME=BINARY ?`
	var definer, security, updatable, definition string
	if err := conn.QueryRowContext(ctx, viewQuery, "identity"+slot.Namespace).Scan(&definer, &security, &updatable, &definition); err != nil ||
		definer != slot.MySQLIdentity.Definer || security != "DEFINER" || updatable != "NO" ||
		!strings.EqualFold(sha(definition), slot.MySQLIdentity.DefinitionSHA256) {
		return nil, fmt.Errorf("administrator InnoDB identity view could not be attested")
	}
	query := "SELECT table_name, table_id, is_sentinel FROM " + mysqlIdentityView(slot.Namespace)
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("InnoDB identities are unavailable")
	}
	defer rows.Close()
	ids, used := make(map[string]string), make(map[string]bool)
	sentinel := false
	for rows.Next() {
		var name, id string
		var control bool
		if len(used) >= 8192 || rows.Scan(&name, &id, &control) != nil || !innodbID(id) || used[id] {
			return nil, fmt.Errorf("ambiguous InnoDB identity evidence")
		}
		used[id] = true
		if control {
			if sentinel || name != "" || id != slot.MySQLIdentity.SentinelID {
				return nil, fmt.Errorf("InnoDB identity sentinel changed")
			}
			sentinel = true
			continue
		}
		if !mysqlTableName.MatchString(name) || ids[name] != "" {
			return nil, fmt.Errorf("unexpected InnoDB identity name")
		}
		ids[name] = id
	}
	if rows.Err() != nil || !sentinel {
		return nil, fmt.Errorf("InnoDB identity evidence is incomplete")
	}
	return ids, nil
}

func verifyMySQLPlainTable(ctx context.Context, conn *sql.Conn, slot scratchSlotTrust, table string) bool {
	const query = `SELECT COUNT(*), COALESCE(SUM(p.PARTITION_NAME IS NULL AND p.SUBPARTITION_NAME IS NULL
			AND BINARY t.ENGINE=BINARY 'InnoDB' AND t.TABLE_TYPE='BASE TABLE'),0)
		FROM information_schema.PARTITIONS p JOIN information_schema.TABLES t
		ON BINARY t.TABLE_SCHEMA=BINARY p.TABLE_SCHEMA AND BINARY t.TABLE_NAME=BINARY p.TABLE_NAME
		WHERE BINARY p.TABLE_SCHEMA=BINARY ? AND BINARY p.TABLE_NAME=BINARY ?`
	var total, plain int
	return conn.QueryRowContext(ctx, query, slot.Namespace, table).Scan(&total, &plain) == nil && total == 1 && plain == 1
}

// LOCK TABLES takes metadata locks before the independent reader checks all
// identities. Only the pinned builder can then drop those locked tables.
func (s *nativeScratchSession) lockMySQLTables(ctx context.Context) (func(), error) {
	trust := s.slot.trust
	var tables []string
	d := dialectFor("mysql")
	for _, table := range s.program.order {
		if _, ok := s.created[table]; ok {
			tables = append(tables, d.QualifyTable(trust.Namespace, table)+" WRITE")
		}
	}
	if len(tables) == 0 {
		return func() {}, nil
	}
	if _, err := s.builder.ExecContext(ctx, "LOCK TABLES "+strings.Join(tables, ", ")); err != nil {
		return nil, fmt.Errorf("could not acquire MySQL cleanup metadata locks")
	}
	released := false
	return func() {
		if released {
			return
		}
		released = true
		if _, err := s.builder.ExecContext(ctx, "UNLOCK TABLES"); err != nil {
			s.uncertain = true
		}
	}, nil
}

func (s *nativeScratchSession) verifyMySQLLockedTables(ctx context.Context) bool {
	trust := s.slot.trust
	if _, err := verifyScratchIdentity(ctx, s.writer.Conn, trust, false, true, s.denied); err != nil ||
		verifyScratchPrivileges(ctx, s.writer.Conn, trust, false) != nil {
		return false
	}
	ids, err := readMySQLIdentities(ctx, s.writer.Conn, trust)
	if err != nil || !maps.Equal(ids, s.created) {
		return false
	}
	for table := range ids {
		if !verifyMySQLPlainTable(ctx, s.writer.Conn, trust, table) {
			return false
		}
	}
	return true
}

func allowedMySQLProgram(p parsedDDL) bool {
	for i := range p.spans {
		// Separate CREATE INDEX could rebuild a table, changing its identity.
		// Inline index-backed key constraints are created with the table.
		if !mysqlTableName.MatchString(p.createAt[i]) {
			return false
		}
	}
	return true
}

// mysqlIdentityDelta applies the deterministic-program identity rule to one
// statement on MySQL. With foreign key checks on, ADD FOREIGN KEY uses the
// copy algorithm and rebuilds the table under a new InnoDB identity, so a
// program cannot assume identities stay fixed the way the grammar's
// CREATE-only programs do.
//
// created is the lease's record before the statement and observed is the
// independently attested projection after it. Every table other than the
// touched one must be unchanged. The touched table may:
//   - for a CREATE TABLE that succeeded, appear with a never-seen identity;
//   - for a CREATE TABLE that the database rejected, stay absent;
//   - for any other statement on a lease-created table, keep its identity
//     or move to one never-seen identity.
//
// Anything else returns an error, and the caller marks the lease uncertain
// so cleanup quarantines the slot instead of dropping an unknown table. On
// success it returns the new record; created is not modified.
func mysqlIdentityDelta(created, observed map[string]string, table string, creates, rejected bool, seen map[string]bool) (map[string]string, error) {
	for name, id := range observed {
		if name != table && created[name] != id {
			return nil, fmt.Errorf("an untouched table's InnoDB identity changed")
		}
	}
	for name := range created {
		if _, ok := observed[name]; !ok && name != table {
			return nil, fmt.Errorf("an untouched table disappeared from the InnoDB projection")
		}
	}
	before, existed := created[table]
	after, present := observed[table]
	fresh := present && after != "" && !seen[after]
	switch {
	case creates && existed:
		return nil, fmt.Errorf("CREATE TABLE ran for a table the lease already created")
	case creates && rejected && present:
		return nil, fmt.Errorf("a rejected CREATE TABLE left a table behind")
	case creates && !rejected && !fresh:
		return nil, fmt.Errorf("a created table has no fresh InnoDB identity")
	case !creates && !existed:
		return nil, fmt.Errorf("statement altered a table the lease did not create")
	case !creates && !present:
		return nil, fmt.Errorf("an altered table disappeared from the InnoDB projection")
	case !creates && after != before && !fresh:
		return nil, fmt.Errorf("an altered table moved to a previously seen InnoDB identity")
	}
	next := maps.Clone(created)
	if present {
		next[table] = after
	}
	return next, nil
}
