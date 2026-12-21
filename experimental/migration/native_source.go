package migration

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
)

// MetadataTrust pins the source for catalog-only reads. It is independent of
// the scratch trust slots and never supplies an execution destination.
type MetadataTrust struct {
	Resource                                         ResourceIdentity
	Route                                            VerifiedRoute
	Namespace, NamespaceID, Principal, User, Version string
}

type NativeMetadataOptions struct {
	Trust            MetadataTrust
	Password         string
	Include, Exclude []string
}

type nativeMetadataSource struct{ options NativeMetadataOptions }

func (t MetadataTrust) Check() error {
	address, err := netip.ParseAddrPort(t.Route.Address)
	if err != nil || address.Port() == 0 || address.Addr().Zone() != "" ||
		dialectFor(t.Resource.Engine) == nil || t.Resource.Server == "" || t.Resource.DatabaseID == "" ||
		t.Resource.Database == "" || t.Namespace == "" || t.NamespaceID == "" || t.Principal == "" || t.User == "" || t.Version == "" {
		return fmt.Errorf("source metadata trust is incomplete")
	}
	if _, err := verifiedTLS(t.Route); err != nil {
		return err
	}
	return nil
}

func NewNativeMetadataSource(opts NativeMetadataOptions) (CatalogReader, error) {
	if err := opts.Trust.Check(); err != nil {
		return nil, err
	}
	if opts.Password == "" {
		return nil, fmt.Errorf("explicit metadata reader credential is required")
	}
	opts.Include, opts.Exclude = slices.Clone(opts.Include), slices.Clone(opts.Exclude)
	opts.Trust.Route.RootPEM = slices.Clone(opts.Trust.Route.RootPEM)
	return &nativeMetadataSource{opts}, nil
}

func (s *nativeMetadataSource) ReadCatalog(ctx context.Context) (Catalog, error) {
	t := s.options.Trust
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	slot := scratchSlotTrust{Resource: t.Resource, Route: t.Route, Writer: scratchLogin{t.User, s.options.Password}}
	connector, err := scratchDriver(slot, false)
	if err != nil {
		return Catalog{}, err
	}
	pinned, err := pinScratch(ctx, connector)
	if err != nil {
		return Catalog{}, err
	}
	defer pinned.close()
	var identity, readOnly string
	switch t.Resource.Engine {
	case "postgres":
		identity = `SELECT ((pg_catalog.pg_control_system()).system_identifier)::text,
			(SELECT oid::text FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database()),
			pg_catalog.current_database(), CURRENT_USER, SESSION_USER, pg_catalog.current_setting('server_version'),
			(SELECT oid::text FROM pg_catalog.pg_namespace WHERE nspname=$1)`
		readOnly = "SET SESSION default_transaction_read_only = on"
	case "mssql":
		identity = `SELECT CONVERT(nvarchar(128),SERVERPROPERTY('ServerName')), CONVERT(varchar(24),DB_ID()),
			DB_NAME(), USER_NAME(), ORIGINAL_LOGIN(), CONVERT(nvarchar(128),SERVERPROPERTY('ProductVersion')),
			CONVERT(varchar(24),SCHEMA_ID(@p1))`
	case "mysql":
		identity = `SELECT @@server_uuid,DATABASE(),DATABASE(),CURRENT_USER(),CURRENT_USER(),@@version,
			(SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE BINARY SCHEMA_NAME=BINARY ?)`
		readOnly = "SET SESSION TRANSACTION READ ONLY"
	}
	var server, id, name, principal, login, version, namespace string
	if err := pinned.QueryRowContext(ctx, identity, t.Namespace).Scan(&server, &id, &name, &principal, &login, &version, &namespace); err != nil || server != t.Resource.Server || id != t.Resource.DatabaseID || name != t.Resource.Database ||
		principal != t.Principal || version != t.Version || namespace != t.NamespaceID ||
		(t.Resource.Engine != "mysql" && login != t.User) {
		return Catalog{}, fmt.Errorf("metadata source identity does not match independent trust")
	}
	if readOnly != "" {
		if _, err := pinned.ExecContext(ctx, readOnly); err != nil {
			return Catalog{}, fmt.Errorf("could not set the metadata session read-only")
		}
		var mode string
		query := "SELECT pg_catalog.current_setting('default_transaction_read_only')"
		if t.Resource.Engine == "mysql" {
			// InnoDB reports NULL for the untouched default counter. A
			// cached value could hide a custom seed or an advanced counter.
			if _, err := pinned.ExecContext(ctx, freshMySQLStats); err != nil {
				return Catalog{}, fmt.Errorf("could not request current MySQL catalog statistics")
			}
			query = "SELECT CAST(@@session.transaction_read_only AS CHAR)"
		}
		if err := pinned.QueryRowContext(ctx, query).Scan(&mode); err != nil || (mode != "on" && mode != "1") {
			return Catalog{}, fmt.Errorf("could not verify metadata session read-only")
		}
	} else {
		var allowed bool
		err := pinned.QueryRowContext(ctx, mssqlMetadataPrivileges, t.Namespace).Scan(&allowed)
		if err != nil || !allowed {
			return Catalog{}, fmt.Errorf("SQL Server metadata principal is not read-only")
		}
		for _, setting := range sqlServerCatalogSettings() {
			if _, err := pinned.ExecContext(ctx, setting); err != nil {
				return Catalog{}, fmt.Errorf("could not set metadata session semantics")
			}
		}
	}
	reader := ScopedCatalog{Metadata: NativeCatalog{Query: pinned.Conn, Engine: t.Resource.Engine, VisibilityAttested: true},
		Schema: t.Namespace, Include: s.options.Include, Exclude: s.options.Exclude, Provenance: "live_metadata_only"}
	catalog, err := reader.ReadCatalog(ctx)
	if err != nil {
		return Catalog{}, err
	}
	if !strings.EqualFold(catalog.Profile.Version, t.Version) {
		return Catalog{}, fmt.Errorf("metadata source version changed")
	}
	return catalog, nil
}

// SourceProtection is the identity and route the native factory must exclude.
func (s *nativeMetadataSource) SourceProtection() (ResourceIdentity, string) {
	return s.options.Trust.Resource, s.options.Trust.Route.Address
}

func SupportedTargetVersion(engine, version string) bool {
	major, err := strconv.Atoi(strings.SplitN(version, ".", 2)[0])
	if err != nil {
		return false
	}
	switch engine {
	case "mssql":
		return major >= 14
	case "postgres":
		return major >= 12
	case "mysql":
		return major >= 8 && supportsMySQLCatalog(version, major)
	}
	return false
}

// mssqlMetadataPrivileges reports whether the SQL Server metadata principal
// is read-only: no sysadmin, not dbo, only view-class server and database
// permissions, and no write, ALTER or CONTROL on the source schema (@p1).
// SQL Server 2022 splits VIEW DEFINITION into granular permissions and
// reports the implied VIEW SECURITY DEFINITION and VIEW PERFORMANCE
// DEFINITION (and their server-level VIEW ANY forms) as effective grants,
// and likewise VIEW DATABASE PERFORMANCE STATE and VIEW DATABASE SECURITY
// STATE for VIEW DATABASE STATE. They are read-only, so the allowlists
// accept them.
const mssqlMetadataPrivileges = `SELECT CONVERT(bit,CASE WHEN IS_SRVROLEMEMBER('sysadmin')=0
	AND USER_NAME()<>'dbo' AND NOT EXISTS(SELECT 1 FROM sys.fn_my_permissions(NULL,'SERVER')
		WHERE permission_name NOT IN ('CONNECT SQL','VIEW ANY DATABASE','VIEW ANY DEFINITION',
			'VIEW ANY SECURITY DEFINITION','VIEW ANY PERFORMANCE DEFINITION'))
	AND NOT EXISTS(SELECT 1 FROM sys.fn_my_permissions(NULL,'DATABASE')
		WHERE permission_name NOT IN ('CONNECT','VIEW DEFINITION','SELECT','VIEW DATABASE STATE',
		'VIEW ANY COLUMN ENCRYPTION KEY DEFINITION','VIEW ANY COLUMN MASTER KEY DEFINITION',
		'VIEW SECURITY DEFINITION','VIEW PERFORMANCE DEFINITION',
		'VIEW DATABASE PERFORMANCE STATE','VIEW DATABASE SECURITY STATE'))
	AND NOT EXISTS(SELECT 1 FROM sys.objects o JOIN sys.schemas s ON o.schema_id=s.schema_id
		WHERE s.name=@p1 AND (HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','INSERT')=1
		OR HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','UPDATE')=1
		OR HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','DELETE')=1
		OR HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','ALTER')=1
		OR HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(o.name),'OBJECT','CONTROL')=1))
	THEN 1 ELSE 0 END)`
