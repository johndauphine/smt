package migration

import (
	"strings"
	"testing"
)

// TestMSSQLPrivilegeChecksAcceptSQLServer2022ViewPermissions pins the
// read-only permissions SQL Server 2022 reports as implied by VIEW
// DEFINITION and VIEW ANY DEFINITION. Without them every SQL Server 2022
// metadata reader granted VIEW DEFINITION fails the read-only check.
func TestMSSQLPrivilegeChecksAcceptSQLServer2022ViewPermissions(t *testing.T) {
	server := []string{"'VIEW ANY SECURITY DEFINITION'", "'VIEW ANY PERFORMANCE DEFINITION'"}
	database := []string{"'VIEW SECURITY DEFINITION'", "'VIEW PERFORMANCE DEFINITION'"}
	for _, name := range append(server, database...) {
		if !strings.Contains(mssqlMetadataPrivileges, name) {
			t.Errorf("metadata privilege check does not allow %s", name)
		}
	}
	for _, name := range server {
		if !strings.Contains(mssqlScratchPrivileges, name) {
			t.Errorf("scratch privilege check does not allow %s", name)
		}
	}
	// Scratch principals never hold VIEW DEFINITION, so the database-level
	// granular forms stay outside the scratch allowlist.
	for _, name := range database {
		if strings.Contains(mssqlScratchPrivileges, name) {
			t.Errorf("scratch privilege check unexpectedly allows %s", name)
		}
	}
}
