package migration

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"net/netip"
	"os"
	"testing"
	"time"
)

func TestScratchVerifiedTransportNoFallbackOrInterpolation(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"lab.invalid"}, IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Minute)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyHash := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	route := scratchRoute{Address: "127.0.0.1:3336", ServerName: "lab.invalid", SPKISHA256: hex.EncodeToString(keyHash[:]),
		RootPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
	config, err := verifiedTLS(route)
	if err != nil || config.InsecureSkipVerify || config.RootCAs == nil || config.MinVersion < tls.VersionTLS12 || config.ServerName != "lab.invalid" {
		t.Fatalf("invalid hardened transport %+v, %v", config, err)
	}
	peer := tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}, VerifiedChains: [][]*x509.Certificate{{cert}}}
	if err := config.VerifyConnection(peer); err != nil {
		t.Fatal(err)
	}
	peer.VerifiedChains = nil
	if err := config.VerifyConnection(peer); err == nil {
		t.Fatal("certificate with no verified chain was admitted")
	}
	route.SPKISHA256 = sha("different pinned key")
	wrong, err := verifiedTLS(route)
	if err != nil {
		t.Fatal(err)
	}
	peer.VerifiedChains = [][]*x509.Certificate{{cert}}
	if err := wrong.VerifyConnection(peer); err == nil {
		t.Fatal("wrong peer key was admitted")
	}
	dial := pinnedDialer{netip.MustParseAddrPort(route.Address)}
	if _, err := dial.DialContext(t.Context(), "tcp", "192.0.2.1:3336"); err == nil {
		t.Fatal("unexpected redirected address was dialled")
	}
	driverConfig := mysqlScratchTransport("scratch", scratchLogin{"fixture", "fixture"}, dial, config)
	if driverConfig.MultiStatements || driverConfig.InterpolateParams || driverConfig.AllowFallbackToPlaintext ||
		!driverConfig.ClientFoundRows || driverConfig.TLS != config || driverConfig.DialFunc == nil {
		t.Fatal("MySQL scratch options permit multi-statement, interpolation, fallback or unverified routing")
	}
	// Guard against ambient libpq service lookup explicitly. Even the test
	// supplies no service file or real credentials.
	t.Setenv("PGSERVICE", "must-not-resolve")
	slot := fakeTrust("postgres", "scratcheast", fixtureMarkerA)
	slot.Route = route
	if _, err := scratchDriver(slot, true); err == nil {
		t.Fatal("ambient PG service was used")
	}
	// Leave the variable absent for the isolated connector construction.
	if err := os.Unsetenv("PGSERVICE"); err != nil {
		t.Fatal(err)
	}
	for _, engine := range []string{"mysql", "postgres", "mssql"} {
		slot := fakeTrust(engine, "scratcheast", fixtureMarkerA)
		slot.Route = route
		if _, err := scratchDriver(slot, true); err != nil {
			t.Fatalf("%s cannot construct its verified connector: %v", engine, err)
		}
	}
}
