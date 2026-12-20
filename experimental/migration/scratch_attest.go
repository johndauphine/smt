package migration

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
)

type scratchSQL struct {
	identity, marker, inventory, lock, unlock string
	setup                                     []string
}

// A metadata connection uses the same explicit session semantics as
// the scratch copies. In particular the driver default for ARITHABORT
// differs from the lab setting. No server or database setting is changed.
func sqlServerCatalogSettings() []string {
	return []string{"SET QUOTED_IDENTIFIER ON", "SET ANSI_NULLS ON", "SET ANSI_WARNINGS ON",
		"SET ANSI_NULL_DFLT_ON ON", "SET ARITHABORT ON", "SET NUMERIC_ROUNDABORT OFF", "SET IMPLICIT_TRANSACTIONS OFF", "SET XACT_ABORT OFF"}
}

// Inventory also covers PostgreSQL routines, operators and types that
// can affect resolution of otherwise built-in names. No application data
// is read. Leave pg_catalog implicit so PostgreSQL searches it before
// the writable schema while still creating tables in the latter.
func scratchDialectSQL(slot scratchSlotTrust) scratchSQL {
	switch slot.Resource.Engine {
	case "postgres":
		return scratchSQL{
			identity: `SELECT ((pg_catalog.pg_control_system()).system_identifier)::text,
				(SELECT oid::text FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database()),
				pg_catalog.current_database(), COALESCE(pg_catalog.current_schema(),''), CURRENT_USER, SESSION_USER,
				pg_catalog.current_setting('server_version'),
				COALESCE(pg_catalog.array_to_string(pg_catalog.current_schemas(false),','),''),
				(SELECT oid::text FROM pg_catalog.pg_namespace WHERE nspname=$1)`,
			marker: `SELECT marker FROM smt_guard.lab_slot WHERE namespace=$1`,
			inventory: `WITH slot AS (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname=$1)
                SELECT relname FROM pg_catalog.pg_class JOIN slot ON slot.oid=relnamespace
                UNION ALL SELECT proname FROM pg_catalog.pg_proc JOIN slot ON slot.oid=pronamespace
                UNION ALL SELECT oprname FROM pg_catalog.pg_operator JOIN slot ON slot.oid=oprnamespace
                UNION ALL SELECT typname FROM pg_catalog.pg_type JOIN slot ON slot.oid=typnamespace
                ORDER BY 1`,
			lock:   `SELECT pg_catalog.pg_try_advisory_lock($1)`,
			unlock: `SELECT pg_catalog.pg_advisory_unlock($1)`,
			setup: []string{"SET search_path TO " + dialectFor("postgres").QuoteIdentifier(slot.Namespace),
				"SET SESSION statement_timeout TO '5s'", "SET SESSION lock_timeout TO '2s'", "SET SESSION DateStyle TO 'ISO, YMD'"},
		}
	case "mssql":
		return scratchSQL{
			identity: `SELECT CONVERT(nvarchar(128),SERVERPROPERTY('ServerName')), CONVERT(varchar(24),DB_ID()),
				DB_NAME(), SCHEMA_NAME(), USER_NAME(), ORIGINAL_LOGIN(), CONVERT(nvarchar(128),SERVERPROPERTY('ProductVersion')), SCHEMA_NAME(),CONVERT(varchar(24),SCHEMA_ID(@p1))`,
			marker: `SELECT marker FROM smt_guard.lab_slot WHERE namespace=@p1`,
			inventory: `SELECT o.name FROM sys.objects o JOIN sys.schemas s ON s.schema_id=o.schema_id
				WHERE s.name=@p1 ORDER BY o.name`,
			lock: `DECLARE @status int; EXEC @status=sys.sp_getapplock @Resource=@p1,@LockMode='Exclusive',
				@LockOwner='Session',@LockTimeout=0,@DbPrincipal='public'; SELECT CONVERT(bit,CASE WHEN @status>=0 THEN 1 ELSE 0 END)`,
			unlock: `DECLARE @status int; EXEC @status=sys.sp_releaseapplock @Resource=@p1,
				@LockOwner='Session',@DbPrincipal='public'; SELECT CONVERT(bit,CASE WHEN @status>=0 THEN 1 ELSE 0 END)`,
			setup: append([]string{"SET LOCK_TIMEOUT 2000"}, sqlServerCatalogSettings()...),
		}
	default:
		return scratchSQL{
			identity: `SELECT @@server_uuid,DATABASE(),DATABASE(),DATABASE(),CURRENT_USER(),CURRENT_USER(),@@version,
				CASE WHEN @@default_storage_engine='InnoDB' AND @@foreign_key_checks=1 AND @@autocommit=1 AND CURRENT_ROLE()='NONE'
				THEN DATABASE() ELSE '' END, (SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE BINARY SCHEMA_NAME=BINARY ?)`,
			marker: `SELECT marker FROM smtguard.lab_slot WHERE namespace=?`,
			inventory: `SELECT TABLE_NAME FROM information_schema.TABLES WHERE BINARY TABLE_SCHEMA=BINARY ?
				UNION ALL SELECT TRIGGER_NAME FROM information_schema.TRIGGERS WHERE BINARY TRIGGER_SCHEMA=BINARY ?
				UNION ALL SELECT ROUTINE_NAME FROM information_schema.ROUTINES WHERE BINARY ROUTINE_SCHEMA=BINARY ?
				UNION ALL SELECT EVENT_NAME FROM information_schema.EVENTS WHERE BINARY EVENT_SCHEMA=BINARY ? ORDER BY 1`,
			lock:   `SELECT GET_LOCK(?,0)`,
			unlock: `SELECT RELEASE_LOCK(?)`,
			setup: []string{"SET NAMES utf8mb4", "SET SESSION default_storage_engine = 'InnoDB'", "SET SESSION lock_wait_timeout = 2",
				"SET SESSION innodb_lock_wait_timeout = 2", "SET SESSION foreign_key_checks = 1", "SET SESSION autocommit = 1"},
		}
	}
}

func verifyScratchIdentity(ctx context.Context, conn *sql.Conn, slot scratchSlotTrust, builder, configured bool, denied []scratchResource) (LabIdentity, error) {
	q := scratchDialectSQL(slot)
	var id LabIdentity
	var databaseName, initialLogin, resolved, namespaceID string
	id.Engine = slot.Resource.Engine
	if err := conn.QueryRowContext(ctx, q.identity, slot.Namespace).Scan(&id.Server, &id.Database, &databaseName, &id.Namespace,
		&id.Principal, &initialLogin, &id.Version, &resolved, &namespaceID); err != nil {
		return LabIdentity{}, fmt.Errorf("could not verify physical scratch session identity")
	}
	actual := scratchResource{id.Engine, id.Server, id.Database, databaseName}
	wantPrincipal, wantLogin := slot.WriterPrincipal, slot.Writer.User
	if builder {
		wantPrincipal, wantLogin = slot.BuilderPrincipal, slot.Builder.User
	}
	if actual != slot.Resource || overlapsResource(actual, denied) || namespaceID != slot.NamespaceID || (configured && id.Namespace != slot.Namespace) ||
		id.Version != slot.Version || id.Principal != wantPrincipal ||
		(id.Engine != "mysql" && initialLogin != wantLogin) {
		return LabIdentity{}, fmt.Errorf("physical scratch resource or principal does not match administrator trust")
	}
	if configured && resolved != slot.Namespace {
		return LabIdentity{}, fmt.Errorf("scratch namespace resolution or session settings are unsafe")
	}
	rows, err := conn.QueryContext(ctx, q.marker, slot.Namespace)
	if err != nil {
		return LabIdentity{}, fmt.Errorf("administrator scratch marker is unavailable")
	}
	defer rows.Close()
	var marker string
	if !rows.Next() || rows.Scan(&marker) != nil || len(marker) != 64 || !digestHex(marker) ||
		!strings.EqualFold(sha(marker), slot.MarkerSHA256) || rows.Next() || rows.Err() != nil {
		return LabIdentity{}, fmt.Errorf("administrator scratch marker did not match")
	}
	id.AdministratorDesignated, id.ProtectedResourcesExcluded, id.NamespaceVerified = true, true, configured
	return id, nil
}

func verifyScratchPrivileges(ctx context.Context, conn *sql.Conn, slot scratchSlotTrust, builder bool) error {
	if slot.Resource.Engine == "mysql" {
		return verifyMySQLGrants(ctx, conn, slot, builder)
	}
	var accepted bool
	var err error
	switch slot.Resource.Engine {
	case "postgres":
		err = conn.QueryRowContext(ctx, pgScratchPrivileges, slot.Namespace, builder).Scan(&accepted)
	case "mssql":
		err = conn.QueryRowContext(ctx, mssqlScratchPrivileges, slot.Namespace, builder).Scan(&accepted)
	}
	if err != nil || !accepted {
		return fmt.Errorf("effective scratch privileges, database exclusion or role separation could not be verified")
	}
	return nil
}

// PostgreSQL can reorder WHERE predicates. The CASE keeps the sequence
// privilege function from receiving an index, toast relation, or other object.
const pgScratchPrivileges = `SELECT
  EXISTS(SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolname=CURRENT_USER
    AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls))
  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolname<>CURRENT_USER AND pg_catalog.pg_has_role(r.oid,'MEMBER'))
  AND NOT pg_catalog.has_database_privilege(pg_catalog.current_database(),'CREATE,TEMP')
  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_database d WHERE d.datname<>pg_catalog.current_database()
    AND d.datallowconn AND pg_catalog.has_database_privilege(d.oid,'CONNECT'))
  AND pg_catalog.has_schema_privilege($1,'USAGE')
  AND pg_catalog.has_schema_privilege($1,'CREATE')=$2
  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace n WHERE n.nspname<>$1 AND pg_catalog.has_schema_privilege(n.oid,'CREATE'))
  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname NOT IN ($1,'pg_catalog','information_schema') AND c.relkind IN ('r','p','v','m','f','S')
    AND NOT (n.nspname='smt_guard' AND c.relname='lab_slot'
      AND NOT pg_catalog.has_table_privilege(c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER'))
    AND pg_catalog.has_table_privilege(c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER'))
  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname NOT IN ($1,'pg_catalog','information_schema')
    AND CASE WHEN c.relkind='S' THEN pg_catalog.has_sequence_privilege(c.oid,'USAGE,SELECT,UPDATE') ELSE false END)`

// SQL Server exposes the marker table's inherited SELECT on its primary-key
// constraint as well. The exception applies only to SELECT on those objects.
const mssqlScratchPrivileges = `SELECT CONVERT(bit,CASE WHEN
  IS_SRVROLEMEMBER('sysadmin')=0 AND USER_NAME()<>'dbo'
  AND NOT EXISTS(SELECT 1 FROM sys.fn_my_permissions(NULL,'SERVER') WHERE permission_name NOT IN ('CONNECT SQL','VIEW ANY DATABASE','VIEW ANY DEFINITION'))
  AND NOT EXISTS(SELECT 1 FROM sys.fn_my_permissions(NULL,'DATABASE')
    WHERE permission_name NOT IN ('CONNECT','VIEW DEFINITION','CREATE TABLE'))
  AND NOT EXISTS(SELECT 1 FROM sys.databases WHERE database_id>4 AND name<>DB_NAME() AND HAS_DBACCESS(name)=1)
  AND HAS_PERMS_BY_NAME(DB_NAME(),'DATABASE','CREATE TABLE')=@p2
  AND HAS_PERMS_BY_NAME(@p1,'SCHEMA','ALTER')=@p2
  AND NOT EXISTS(SELECT 1 FROM sys.schemas s WHERE s.name<>@p1 AND HAS_PERMS_BY_NAME(s.name,'SCHEMA','ALTER')=1)
  AND NOT EXISTS(SELECT 1 FROM sys.objects o JOIN sys.schemas s ON s.schema_id=o.schema_id
    WHERE s.name<>@p1 AND o.is_ms_shipped=0 AND (
      HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','INSERT')=1 OR
      HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','UPDATE')=1 OR
      HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','DELETE')=1 OR
      HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','ALTER')=1 OR
      HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','CONTROL')=1 OR
      HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','EXECUTE')=1 OR
      (NOT (s.name='smt_guard' AND (
        o.name='lab_slot' AND o.type='U' OR
        o.type='PK' AND o.parent_object_id=OBJECT_ID(N'smt_guard.lab_slot',N'U')))
       AND HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','SELECT')=1)))
  THEN 1 ELSE 0 END)`

func verifyMySQLGrants(ctx context.Context, conn *sql.Conn, slot scratchSlotTrust, builder bool) error {
	rows, err := conn.QueryContext(ctx, "SHOW GRANTS FOR CURRENT_USER")
	if err != nil {
		return fmt.Errorf("could not inspect effective MySQL grants")
	}
	defer rows.Close()
	var statements []string
	for rows.Next() {
		var grant string
		if err := rows.Scan(&grant); err != nil || len(statements) >= 16 {
			return fmt.Errorf("could not inspect bounded MySQL grants")
		}
		statements = append(statements, grant)
	}
	if rows.Err() != nil || !slot.MySQLIdentity.valid() || !allowedMySQLGrants(statements, slot.Resource.Database, builder) {
		return fmt.Errorf("MySQL grants exceed the attested scratch role")
	}
	return nil
}

func allowedMySQLGrants(statements []string, database string, builder bool) bool {
	if !slotName(database) {
		return false
	}
	var allowed []string
	if builder {
		// INDEX lets a deterministic program's separate CREATE INDEX run;
		// mysqlIdentityDelta already accepts the table rebuild it may cause,
		// as it does for ADD FOREIGN KEY. Whole-script candidates stay
		// limited to inline indexes by allowedMySQLProgram.
		allowed = []string{"SELECT", "CREATE", "DROP", "REFERENCES", "INDEX", "LOCK TABLES"}
	} else {
		allowed = []string{"SELECT", "INSERT", "UPDATE", "DELETE"}
	}
	have, identity := make(map[string]bool), make(map[string]bool)
	marker := false
	for _, statement := range statements {
		if len(statement) > 2048 || !strings.HasPrefix(statement, "GRANT ") ||
			strings.Contains(statement, " WITH ") || strings.Contains(statement, " REQUIRE ") {
			return false
		}
		before, principal, ok := strings.Cut(strings.TrimPrefix(statement, "GRANT "), " TO ")
		if !ok || !mysqlGrantPrincipal(principal) {
			return false
		}
		privs, scope, ok := strings.Cut(before, " ON ")
		if !ok {
			return false
		}
		switch scope {
		case "*.*":
			if privs != "USAGE" {
				return false
			}
		case "`smtguard`.`lab_slot`":
			if privs != "SELECT" {
				return false
			}
			marker = true
		case mysqlIdentityView(database):
			for _, privilege := range strings.Split(privs, ",") {
				privilege = strings.TrimSpace(privilege)
				if privilege != "SELECT" && privilege != "SHOW VIEW" {
					return false
				}
				identity[privilege] = true
			}
		case "`" + database + "`.*":
			for _, priv := range strings.Split(privs, ",") {
				priv = strings.TrimSpace(priv)
				if !slices.Contains(allowed, priv) {
					return false
				}
				have[priv] = true
			}
		default:
			return false
		}
	}
	return marker && identity["SELECT"] && identity["SHOW VIEW"] && len(have) == len(allowed)
}

// This subset accepts ordinary backtick-quoted account and host names only.
// Other SHOW GRANTS representations require a separately reviewed parser.
func mysqlGrantPrincipal(text string) bool {
	a, b, found := strings.Cut(text, "@")
	for _, token := range []string{a, b} {
		if len(token) < 3 || token[0] != 96 || token[len(token)-1] != 96 ||
			strings.ContainsAny(token[1:len(token)-1], "`'\r\n,;") {
			return false
		}
	}
	return found
}

func scratchInventory(ctx context.Context, conn *sql.Conn, slot scratchSlotTrust) ([]string, error) {
	args := []any{slot.Namespace}
	if slot.Resource.Engine == "mysql" {
		args = []any{slot.Namespace, slot.Namespace, slot.Namespace, slot.Namespace}
	}
	rows, err := conn.QueryContext(ctx, scratchDialectSQL(slot).inventory, args...)
	if err != nil {
		return nil, fmt.Errorf("scratch inventory is unavailable")
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if len(names) >= 8192 || rows.Scan(&name) != nil {
			return nil, fmt.Errorf("scratch inventory is invalid or exceeds the bound")
		}
		names = append(names, name)
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("scratch inventory could not be confirmed")
	}
	return names, nil
}
