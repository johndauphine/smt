package migration

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"sync"
)

// ResourceIdentity is supplied from an administrator's independent inventory.
type ResourceIdentity = scratchResource
type VerifiedRoute = scratchRoute

// LabTrust contains machine and role identities only. Credentials are passed
// separately by the caller and never serialized in evidence.
type LabTrust struct {
	Resource                                      ResourceIdentity
	Route                                         VerifiedRoute
	Namespace, NamespaceID, MarkerSHA256, Version string
	BuilderPrincipal, WriterPrincipal             string
	BuilderUser, WriterUser                       string
	MySQLIdentity                                 MySQLIdentityTrust `json:",omitempty,omitzero"`
}

type LabInventory struct {
	Version            int
	Source, Target     LabTrust
	Protected          []ResourceIdentity
	ProtectedAddresses []string
}

type LabPasswords struct{ Builder, Writer string }

type NativeScratchOptions struct {
	Inventory      LabInventory
	Source, Target LabPasswords
	Journal        *FileLeaseJournal
}

func (t LabTrust) slot(secrets LabPasswords) scratchSlotTrust {
	return scratchSlotTrust{Resource: t.Resource, Route: t.Route, Namespace: t.Namespace, NamespaceID: t.NamespaceID,
		MarkerSHA256: t.MarkerSHA256, Version: t.Version, BuilderPrincipal: t.BuilderPrincipal, WriterPrincipal: t.WriterPrincipal,
		Builder: scratchLogin{t.BuilderUser, secrets.Builder}, Writer: scratchLogin{t.WriterUser, secrets.Writer}, MySQLIdentity: t.MySQLIdentity}
}

func (i LabInventory) config(source, target LabPasswords) nativeScratchConfig {
	return nativeScratchConfig{Source: i.Source.slot(source), Target: i.Target.slot(target),
		Protected: i.Protected, ProtectedAddresses: i.ProtectedAddresses}
}

// Check verifies independent trust before credential resolution or dialing.
func (i LabInventory) Check() error {
	if i.Version != 1 || len(i.Protected) == 0 || len(i.ProtectedAddresses) == 0 {
		return fmt.Errorf("scratch requires a versioned independent inventory with protected servers and addresses")
	}
	for _, r := range i.Protected {
		if dialectFor(r.Engine) == nil || r.Server == "" || r.DatabaseID == "" || r.Database == "" {
			return fmt.Errorf("protected source or deployment identity is incomplete")
		}
	}
	for _, slot := range []LabTrust{i.Source, i.Target} {
		if slot.Resource.Engine == "mysql" && !slot.MySQLIdentity.valid() {
			return fmt.Errorf("%s", mySQLScratchCapabilityGap)
		}
		for _, r := range i.Protected {
			if strings.EqualFold(slot.Resource.Server, r.Server) {
				return fmt.Errorf("scratch is on a protected server")
			}
		}
		if _, err := verifiedTLS(slot.Route); err != nil {
			return err
		}
	}
	return validateScratchConfig(i.config(LabPasswords{}, LabPasswords{}))
}

// Protects verifies that the selected source is covered in both independent
// inventories. Aliases in migration YAML cannot weaken this binding.
func (i LabInventory) Protects(resource ResourceIdentity, route string) bool {
	addr, err := netip.ParseAddrPort(route)
	if err != nil {
		return false
	}
	return slices.Contains(i.Protected, resource) && slices.ContainsFunc(i.ProtectedAddresses, func(raw string) bool {
		p, err := netip.ParseAddrPort(raw)
		return err == nil && p.Addr().Unmap() == addr.Addr().Unmap() && p.Port() == addr.Port()
	})
}

func (i LabInventory) ProtectionDigest() string {
	var resources, addresses []string
	for _, r := range i.Protected {
		resources = append(resources, jsonDigest(r))
	}
	for _, addr := range i.ProtectedAddresses {
		p, err := netip.ParseAddrPort(addr)
		if err == nil {
			addresses = append(addresses, netip.AddrPortFrom(p.Addr().Unmap(), p.Port()).String())
		}
	}
	slices.Sort(resources)
	slices.Sort(addresses)
	return jsonDigest([2][]string{slices.Compact(resources), slices.Compact(addresses)})
}

// NativeScratch provides the reviewed scratch-only factory. Constructing it
// dials nothing. There is no production endpoint or apply operation.
type NativeScratch struct {
	runner    *nativeScratch
	inventory LabInventory
	mu        sync.Mutex
	attested  *ScratchPair
}

// NewNativeScratch requires independent lab trust, a durable lease journal and
// separately supplied credentials. It never reads credentials from the environment.
func NewNativeScratch(opts NativeScratchOptions) (*NativeScratch, error) {
	if err := opts.Inventory.Check(); err != nil {
		return nil, err
	}
	if opts.Journal == nil || opts.Journal.path == "" || opts.Source.Builder == "" || opts.Source.Writer == "" ||
		opts.Target.Builder == "" || opts.Target.Writer == "" {
		return nil, fmt.Errorf("four explicit scratch credentials and a durable lease journal are required")
	}
	if opts.Source.Builder == opts.Source.Writer || opts.Target.Builder == opts.Target.Writer {
		return nil, fmt.Errorf("construction and write roles require distinct credentials")
	}
	f, err := newScratchWithConnector(opts.Inventory.config(opts.Source, opts.Target), connectVerifiedScratch)
	if err != nil {
		return nil, err
	}
	f.journal, f.protection = opts.Journal, opts.Inventory.ProtectionDigest()
	inventory := opts.Inventory
	inventory.Protected = slices.Clone(inventory.Protected)
	inventory.ProtectedAddresses = slices.Clone(inventory.ProtectedAddresses)
	return &NativeScratch{runner: f, inventory: inventory}, nil
}

func (f *NativeScratch) Attest(ctx context.Context) (ScratchPair, error) {
	if f == nil || f.runner == nil {
		return ScratchPair{}, fmt.Errorf("native scratch was not constructed from trust")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attested = nil
	pair, err := f.runner.attest(ctx)
	if err == nil {
		copy := pair
		f.attested = &copy
	}
	return pair, err
}
func (f *NativeScratch) ProtectionDigest() string {
	if f == nil || f.runner == nil {
		// Plan and Replay require a verified inventory digest before use.
		return ""
	}
	return f.runner.protection
}
func (f *NativeScratch) Validate(ctx context.Context, r ValidationRequest) (bool, error) {
	return f.runner.Validate(ctx, r)
}
func (*NativeScratch) Open(context.Context, ScratchRequest) (ScratchSession, Build, error) {
	// A public caller can attest or validate, but only the admitted workflow
	// can dispatch native execution after catalog and replay checks.
	return nil, Build{}, fmt.Errorf("native scratch must be opened by Plan or Replay")
}
func (f *NativeScratch) checkAttestedPair(pair ScratchPair) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attested != nil && *f.attested == pair
}

func openWorkflowScratch(ctx context.Context, factory ScratchFactory, req ScratchRequest) (ScratchSession, Build, error) {
	if native, ok := factory.(*NativeScratch); ok {
		return native.runner.Open(ctx, req)
	}
	return factory.Open(ctx, req)
}

// DraftValidator validates the complete candidate without opening a session.
type DraftValidator struct{}

func (DraftValidator) Validate(ctx context.Context, req ValidationRequest) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	_, err := ParseScratchDDL(req)
	return err == nil, nil
}
func (DraftValidator) Open(context.Context, ScratchRequest) (ScratchSession, Build, error) {
	return nil, Build{}, fmt.Errorf("static draft does not support rehearsal")
}

func (f *NativeScratch) ProtectsSource(resource ResourceIdentity, address string) bool {
	return f.inventory.Protects(resource, address)
}
