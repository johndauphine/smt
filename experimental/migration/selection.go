package migration

import (
	"fmt"
	"net/netip"
	"net/url"
	"slices"
	"strings"
)

type GenerationMode string

const (
	Auto          GenerationMode = "auto"
	AI            GenerationMode = "ai"
	Deterministic GenerationMode = "deterministic"
)

type Selection struct {
	ConfigMode, Override GenerationMode
	Configured           bool // the host explicitly configured migration roles
	Draft, Apply         bool
	ApplySuggested       bool
	LegacyAI             bool
	NonLegacyFidelity    bool
	LossyFallback        bool
	InteractiveUI        bool
	AllowCloud           bool
}

// ResolveSelection is pure. Configured concerns migration generation only.
func ResolveSelection(s Selection) (GenerationMode, error) {
	valid := func(mode GenerationMode) bool {
		return mode == "" || mode == Auto || mode == AI || mode == Deterministic
	}
	if !valid(s.ConfigMode) || !valid(s.Override) {
		return "", fmt.Errorf("generation must be auto, ai, or deterministic")
	}
	if s.Draft && (s.Apply || s.ApplySuggested) {
		return "", fmt.Errorf("--draft-only cannot be combined with --apply or --apply-suggested")
	}
	mode := s.ConfigMode
	if s.Override != "" {
		mode = s.Override
	}
	if s.InteractiveUI {
		if s.Draft || s.AllowCloud || s.Override == AI {
			return "", fmt.Errorf("AI migration is unavailable in the TUI")
		}
		mode = Deterministic
	}
	if mode == "" || mode == Auto {
		mode = Deterministic
		if s.Configured {
			mode = AI
		}
	}
	if mode == Deterministic {
		if s.Draft || s.AllowCloud {
			return "", fmt.Errorf("--draft-only and --allow-cloud require AI generation")
		}
		return mode, nil
	}
	if !s.Configured {
		return "", fmt.Errorf("AI generation requires ai_migration configuration or two caller-supplied roles")
	}
	if s.Apply || s.ApplySuggested || s.LegacyAI || s.NonLegacyFidelity || s.LossyFallback {
		return "", fmt.Errorf("AI generation conflicts with apply, legacy AI review or fixes, opt-in fidelity, or lossy fallback")
	}
	return mode, nil
}

// ProviderRoute identifies the route independently of credential material.
// The host must enforce this origin in its transport, including redirects.
type ProviderRoute struct {
	Model, Endpoint string
	Kind            HTTPModelKind
}

type Disclosure struct {
	LocalOnly        bool
	AllowedOrigins   []string
	AllowedEndpoints []string
}

func ProviderOrigin(route ProviderRoute) (origin string, local bool, err error) {
	u, err := url.Parse(route.Endpoint)
	if err != nil || route.Model == "" || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
		u.RawQuery != "" || u.Opaque != "" || (u.Scheme != "https" && u.Scheme != "http") {
		return "", false, fmt.Errorf("invalid provider route")
	}
	// Require a loopback literal for the local-only policy. The dialer must
	// independently preserve this route, including following no redirects.
	addr, parseErr := netip.ParseAddr(u.Hostname())
	local = parseErr == nil && addr.Zone() == "" && addr.Unmap().IsLoopback()
	if !local && u.Scheme != "https" {
		return "", false, fmt.Errorf("remote provider route requires HTTPS")
	}
	return u.Scheme + "://" + strings.ToLower(u.Host), local, nil
}

func (d Disclosure) Check(route ProviderRoute) error {
	origin, local, err := ProviderOrigin(route)
	if err != nil {
		return err
	}
	if !local && (d.LocalOnly || !slices.Contains(d.AllowedOrigins, origin)) {
		return fmt.Errorf("remote provider origin requires scoped disclosure consent")
	}
	return nil
}

// LabIdentity is returned by the caller's independent administrator and
// connected-session attester. Configuration names alone cannot establish it.
type LabIdentity struct {
	Engine, Server, Database, Namespace, Principal, Lease string
	Version                                               string
	AdministratorDesignated, ProtectedResourcesExcluded   bool
	PrivilegesVerified, NamespaceVerified, CleanupReady   bool
}

// CheckLabPair rejects incomplete or overlapping attestations. A future
// adapter must independently discover these identities and verify privileges;
// this check by itself does not attest a server or authorize any execution.
func CheckLabPair(source, target LabIdentity, sourceEngine, targetEngine string) error {
	for _, lab := range []struct {
		id     LabIdentity
		engine string
	}{{source, sourceEngine}, {target, targetEngine}} {
		id := lab.id
		if id.Engine != lab.engine || id.Engine == "" || id.Server == "" || id.Database == "" ||
			id.Namespace == "" || id.Principal == "" || id.Lease == "" ||
			!id.AdministratorDesignated || !id.ProtectedResourcesExcluded || !id.PrivilegesVerified ||
			!id.NamespaceVerified || !id.CleanupReady {
			return fmt.Errorf("scratch identity, privileges, or cleanup readiness is unverified")
		}
	}
	if source.Lease == target.Lease ||
		(source.Server == target.Server && source.Database == target.Database &&
			(source.Namespace == target.Namespace || source.Principal == target.Principal || source.Engine == "mysql" || target.Engine == "mysql")) {
		return fmt.Errorf("source and target scratch leases overlap")
	}
	return nil
}
