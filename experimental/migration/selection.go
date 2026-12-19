package migration

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"slices"
	"strings"
)

// GenerationMode names how `smt create` produces target DDL.
type GenerationMode string

const (
	// Auto selects AI when migration roles are configured and
	// deterministic generation otherwise.
	Auto GenerationMode = "auto"
	// AI is whole-script mode: one model call writes the complete target
	// script, which is validated as a whole and rehearsed in scratch.
	AI GenerationMode = "ai"
	// Deterministic uses only SMT's Go renderer, with no model calls.
	Deterministic GenerationMode = "deterministic"
	// Hybrid lets the deterministic renderer write all the DDL it can and
	// asks the model only for the gaps it refuses. It is recognised so that
	// configurations and flags can name it, but ResolveSelection refuses it
	// with ErrHybridUnavailable until it is implemented. See
	// docs/hybrid-ai-migration-plan.md, phases 0 to 3.
	Hybrid GenerationMode = "hybrid"
)

// ErrHybridUnavailable reports that hybrid generation was requested before
// it is implemented. It is distinct from an unknown mode, so callers and
// operators can tell "planned but not ready" from a typing mistake. No
// model, credential, database or scratch resource is touched first.
var ErrHybridUnavailable = errors.New("hybrid generation is planned but not available yet; use auto, ai or deterministic")

// Selection carries everything that decides the generation mode for one
// `smt create` invocation, before any credential, pool or model exists.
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
	// Verify asks to rehearse SMT's own deterministic renderer output in
	// attested scratch (decision 6) instead of writing or applying it. It
	// needs the resolved mode to be deterministic and a configured
	// ai_migration block for the test author and scratch labs. It never
	// applies, and it may disclose to a remote test author with AllowCloud.
	Verify bool
}

// ResolveSelection is pure. Configured concerns migration generation only.
//
// It resolves Auto to AI or Deterministic and returns an explicit AI or
// Deterministic request as given. It never returns Hybrid: a request that
// resolves to Hybrid fails with ErrHybridUnavailable.
func ResolveSelection(s Selection) (GenerationMode, error) {
	valid := func(mode GenerationMode) bool {
		return mode == "" || mode == Auto || mode == AI || mode == Deterministic || mode == Hybrid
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
		if s.Draft || s.AllowCloud || s.Override == AI || s.Override == Hybrid {
			return "", fmt.Errorf("AI migration is unavailable in the TUI")
		}
		mode = Deterministic
	}
	// Refuse before the configured and conflict checks, so the operator
	// learns the mode itself is unavailable rather than chasing settings
	// that would not make it work either.
	if mode == Hybrid {
		return "", ErrHybridUnavailable
	}
	if mode == "" || mode == Auto {
		mode = Deterministic
		if s.Configured {
			mode = AI
		}
	}
	if s.Verify {
		return mode, checkVerifySelection(s, mode)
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

// checkVerifySelection holds the rules for rehearsing the deterministic
// renderer's output. The rehearsal runs the renderer with legacy fidelity
// and the fail unknown-type policy, so a configuration that would make
// `smt create` render anything else is refused rather than verified under
// different settings.
func checkVerifySelection(s Selection, mode GenerationMode) error {
	switch {
	case mode != Deterministic:
		return fmt.Errorf("--verify requires deterministic generation")
	case s.InteractiveUI:
		return fmt.Errorf("--verify is unavailable in the TUI")
	case s.Draft || s.Apply || s.ApplySuggested:
		return fmt.Errorf("--verify cannot be combined with --draft-only, --apply or --apply-suggested")
	case !s.Configured:
		return fmt.Errorf("--verify requires ai_migration configuration for the test author and scratch labs")
	case s.LegacyAI || s.NonLegacyFidelity || s.LossyFallback:
		return fmt.Errorf("--verify conflicts with legacy AI review or fixes, opt-in fidelity, or lossy fallback")
	}
	return nil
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
