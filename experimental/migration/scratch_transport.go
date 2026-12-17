package migration

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	gomssql "github.com/microsoft/go-mssqldb"
	"github.com/microsoft/go-mssqldb/msdsn"
)

// liveScratchReviewed is the single production connector gate. Change it only
// after separate review of this adapter and explicit live-test authorization.
// The CLI does not construct this factory.
const liveScratchReviewed = false

type scratchLogin struct {
	User, Password string
}

type scratchRoute struct {
	Address, ServerName, SPKISHA256 string
	RootPEM                         []byte
}

type scratchResource struct {
	Engine, Server, DatabaseID, Database string
}

type scratchSlotTrust struct {
	Resource                                      scratchResource
	Route                                         scratchRoute
	Namespace, NamespaceID, MarkerSHA256, Version string
	BuilderPrincipal, WriterPrincipal             string
	Builder, Writer                               scratchLogin
}

type nativeScratchConfig struct {
	Source, Target     scratchSlotTrust
	Protected          []scratchResource
	ProtectedAddresses []string
}

type pinnedScratch struct {
	*sql.Conn
	db *sql.DB
}

func (p *pinnedScratch) close() error {
	return closeScratchConnections(p.Conn.Close, p.db.Close)
}

type scratchConnector func(context.Context, scratchSlotTrust, bool) (*pinnedScratch, error)

func newNativeScratch(config nativeScratchConfig) (*nativeScratch, error) {
	if !liveScratchReviewed {
		return nil, fmt.Errorf("native scratch connections are disabled pending execution review")
	}
	return newScratchWithConnector(config, connectVerifiedScratch)
}

func validateScratchConfig(config nativeScratchConfig) error {
	protectedIPs := make(map[netip.AddrPort]bool, len(config.ProtectedAddresses))
	for _, raw := range config.ProtectedAddresses {
		addr, err := netip.ParseAddrPort(raw)
		if err != nil || addr.Addr().Zone() != "" || addr.Port() == 0 {
			return fmt.Errorf("invalid protected route identity")
		}
		protectedIPs[netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port())] = true
	}
	for _, slot := range []scratchSlotTrust{config.Source, config.Target} {
		r := slot.Resource
		address, err := netip.ParseAddrPort(slot.Route.Address)
		if dialectFor(r.Engine) == nil || !validText(r.Server) || !validText(r.DatabaseID) ||
			!slotName(r.Database) || !slotName(slot.Namespace) || !validText(slot.NamespaceID) || !validText(slot.Version) ||
			!validText(slot.BuilderPrincipal) || !validText(slot.WriterPrincipal) || slot.BuilderPrincipal == slot.WriterPrincipal ||
			!validText(slot.Builder.User) || !validText(slot.Writer.User) || slot.Builder.User == slot.Writer.User ||
			err != nil || address.Port() == 0 || address.Addr().Zone() != "" || address.Addr().IsUnspecified() ||
			!digestHex(slot.MarkerSHA256) || !digestHex(slot.Route.SPKISHA256) || slot.Route.ServerName == "" || len(slot.Route.RootPEM) == 0 {
			return fmt.Errorf("incomplete or invalid administrator scratch trust")
		}
		if r.Engine == "mysql" && (r.Database != slot.Namespace || r.Database == "smtguard") ||
			r.Engine == "postgres" && (slot.Namespace == "pg_catalog" || slot.Namespace == "information_schema" || slot.Namespace == "public" || slot.Namespace == "smt_guard") ||
			r.Engine == "mssql" && (slot.Namespace == "dbo" || slot.Namespace == "sys" || slot.Namespace == "guest" || slot.Namespace == "smt_guard") {
			return fmt.Errorf("unsupported or reserved scratch namespace")
		}
		if protectedIPs[netip.AddrPortFrom(address.Addr().Unmap(), address.Port())] || overlapsResource(r, config.Protected) {
			return fmt.Errorf("scratch trust overlaps a protected resource")
		}
	}
	a, b := config.Source, config.Target
	if overlapsResource(a.Resource, []scratchResource{b.Resource}) || a.MarkerSHA256 == b.MarkerSHA256 ||
		(a.Resource.Engine == b.Resource.Engine && a.Resource.Server == b.Resource.Server &&
			(a.Builder.User == b.Builder.User || a.Builder.User == b.Writer.User || a.Writer.User == b.Builder.User || a.Writer.User == b.Writer.User)) {
		return fmt.Errorf("scratch slots or principals overlap")
	}
	return nil
}

func overlapsResource(actual scratchResource, protected []scratchResource) bool {
	for _, deny := range protected {
		if deny.Engine == actual.Engine && deny.Server == actual.Server &&
			(deny.DatabaseID == actual.DatabaseID || deny.Database == actual.Database) {
			return true
		}
	}
	return false
}

func slotName(name string) bool {
	// No '_' in a MySQL database-level GRANT scope: it can be a wildcard.
	// Use this restricted identifier convention across the reviewed subset.
	if len(name) == 0 || len(name) > 48 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if !(c >= 'a' && c <= 'z' || i > 0 && ddlDigit(c)) {
			return false
		}
	}
	return true
}

func digestHex(value string) bool {
	data, err := hex.DecodeString(value)
	return err == nil && len(data) == sha256.Size
}

func verifiedTLS(route scratchRoute) (*tls.Config, error) {
	root := x509.NewCertPool()
	if !root.AppendCertsFromPEM(route.RootPEM) || !digestHex(route.SPKISHA256) || route.ServerName == "" {
		return nil, fmt.Errorf("missing scratch CA, certificate identity, or key pin")
	}
	pin, _ := hex.DecodeString(route.SPKISHA256)
	return &tls.Config{
		RootCAs: root, ServerName: route.ServerName, MinVersion: tls.VersionTLS12,
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.VerifiedChains) == 0 || len(state.PeerCertificates) == 0 {
				return fmt.Errorf("scratch certificate chain is unverified")
			}
			got := sha256.Sum256(state.PeerCertificates[0].RawSubjectPublicKeyInfo)
			if subtle.ConstantTimeCompare(got[:], pin) != 1 {
				return fmt.Errorf("scratch certificate key does not match the trusted pin")
			}
			return nil
		},
	}, nil
}

type pinnedDialer struct{ addr netip.AddrPort }

func (d pinnedDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	requested, err := netip.ParseAddrPort(address)
	if err != nil || requested != d.addr || (network != "tcp" && network != "tcp4" && network != "tcp6") {
		return nil, fmt.Errorf("driver requested an unattested scratch route")
	}
	return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, d.addr.String())
}

func scratchDriver(slot scratchSlotTrust, builder bool) (driver.Connector, error) {
	configTLS, err := verifiedTLS(slot.Route)
	if err != nil {
		return nil, err
	}
	addr, err := netip.ParseAddrPort(slot.Route.Address)
	if err != nil {
		return nil, fmt.Errorf("scratch address is invalid")
	}
	dialer := pinnedDialer{addr}
	login := slot.Writer
	if builder {
		login = slot.Builder
	}
	if login.Password == "" {
		return nil, fmt.Errorf("scratch login requires an explicit credential")
	}
	switch slot.Resource.Engine {
	case "mysql":
		return gomysql.NewConnector(mysqlScratchTransport(slot.Resource.Database, login, dialer, configTLS))

	case "mssql":
		connector := gomssql.NewConnectorConfig(msdsn.Config{
			Host: addr.Addr().String(), Port: uint64(addr.Port()), Database: slot.Resource.Database,
			User: login.User, Password: login.Password, Protocols: []string{"tcp"}, DisableRetry: true,
			Encryption: msdsn.EncryptionRequired, TLSConfig: configTLS, HostInCertificateProvided: true,
			DialTimeout: 5 * time.Second,
		})
		connector.Dialer = dialer
		return connector, nil
	case "postgres":
		u := url.URL{Scheme: "postgresql", Host: addr.String(), Path: "/" + slot.Resource.Database,
			User: url.UserPassword(login.User, login.Password)}
		// pgx parses named services and passfiles from the ambient profile
		// even before dialing. Decline named services and use no passfile.
		if _, configured := os.LookupEnv("PGSERVICE"); configured {
			return nil, fmt.Errorf("ambient PostgreSQL service settings are unsupported for scratch")
		}
		q := url.Values{"sslmode": {"disable"}, "passfile": {os.DevNull}, "connect_timeout": {"5"},
			"sslnegotiation": {"postgres"}, "target_session_attrs": {"any"}, "krbsrvname": {""}, "krbspn": {""},
			"port": {strconv.Itoa(int(addr.Port()))}}
		u.RawQuery = q.Encode()
		cfg, err := pgx.ParseConfig(u.String())
		if err != nil {
			return nil, fmt.Errorf("invalid isolated PostgreSQL transport configuration")
		}
		cfg.TLSConfig, cfg.Fallbacks, cfg.DialFunc = configTLS, nil, dialer.DialContext
		cfg.RuntimeParams = map[string]string{"application_name": "smt-scratch"}
		cfg.LookupFunc = func(_ context.Context, host string) ([]string, error) {
			if host != addr.Addr().String() {
				return nil, fmt.Errorf("driver requested an unattested scratch host")
			}
			return []string{host}, nil
		}
		cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
		return stdlib.GetConnector(*cfg), nil
	default:
		return nil, fmt.Errorf("unsupported live scratch engine")
	}
}

func mysqlScratchTransport(database string, login scratchLogin, dialer pinnedDialer, configTLS *tls.Config) *gomysql.Config {
	cfg := gomysql.NewConfig()
	cfg.Net, cfg.Addr, cfg.DBName = "tcp", dialer.addr.String(), database
	cfg.User, cfg.Passwd, cfg.TLS = login.User, login.Password, configTLS
	cfg.AllowFallbackToPlaintext, cfg.MultiStatements, cfg.InterpolateParams = false, false, false
	cfg.ClientFoundRows = true
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 5*time.Second, 10*time.Second, 10*time.Second
	cfg.DialFunc = dialer.DialContext
	return cfg
}

func pinScratch(ctx context.Context, connector driver.Connector) (*pinnedScratch, error) {
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(0)
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("could not establish a pinned scratch session")
	}
	return &pinnedScratch{Conn: conn, db: db}, nil
}

func connectVerifiedScratch(ctx context.Context, slot scratchSlotTrust, builder bool) (*pinnedScratch, error) {
	connector, err := scratchDriver(slot, builder)
	if err != nil {
		return nil, err
	}
	return pinScratch(ctx, connector)
}
