package migration

import (
	"strings"
	"testing"
)

// permissionScopes splits a SQL Server privilege check into the text of its
// server-level and database-level fn_my_permissions allowlists, so each
// permission can be pinned to the scope it belongs to.
func permissionScopes(t *testing.T, query string) (server, database string) {
	t.Helper()
	const serverMark, databaseMark = "fn_my_permissions(NULL,'SERVER')", "fn_my_permissions(NULL,'DATABASE')"
	s, d := strings.Index(query, serverMark), strings.Index(query, databaseMark)
	if s < 0 || d < s {
		t.Fatalf("privilege check lacks ordered server and database allowlists")
	}
	database = query[d:]
	if end := strings.Index(database, "))"); end >= 0 {
		database = database[:end]
	}
	return query[s:d], database
}

// TestMSSQLMetadataPrivilegesAcceptSQLServer2022ViewPermissions pins the
// read-only permissions SQL Server 2022 reports as implied by VIEW
// DEFINITION, VIEW ANY DEFINITION and VIEW DATABASE STATE, each in its
// own scope. Without them a
// metadata reader granted database-level VIEW DEFINITION fails the
// read-only check on SQL Server 2022.
func TestMSSQLMetadataPrivilegesAcceptSQLServer2022ViewPermissions(t *testing.T) {
	server, database := permissionScopes(t, mssqlMetadataPrivileges)
	for _, name := range []string{"'VIEW ANY SECURITY DEFINITION'", "'VIEW ANY PERFORMANCE DEFINITION'"} {
		if !strings.Contains(server, name) {
			t.Errorf("server allowlist does not allow %s", name)
		}
		if strings.Contains(database, name) {
			t.Errorf("database allowlist unexpectedly allows %s", name)
		}
	}
	for _, name := range []string{"'VIEW SECURITY DEFINITION'", "'VIEW PERFORMANCE DEFINITION'",
		"'VIEW DATABASE PERFORMANCE STATE'", "'VIEW DATABASE SECURITY STATE'"} {
		if !strings.Contains(database, name) {
			t.Errorf("database allowlist does not allow %s", name)
		}
		if strings.Contains(server, name) {
			t.Errorf("server allowlist unexpectedly allows %s", name)
		}
	}
}

// TestMSSQLScratchPrivilegesUnchangedBySQLServer2022Names keeps the scratch
// allowlist at its reviewed contract: the SQL Server 2022 granular view
// permissions are accepted only for metadata readers.
func TestMSSQLScratchPrivilegesUnchangedBySQLServer2022Names(t *testing.T) {
	for _, name := range []string{"SECURITY DEFINITION", "PERFORMANCE DEFINITION",
		"PERFORMANCE STATE", "SECURITY STATE"} {
		if strings.Contains(mssqlScratchPrivileges, name) {
			t.Errorf("scratch privilege check unexpectedly allows %s", name)
		}
	}
}
