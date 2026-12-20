package migration

import (
	"fmt"
	"net/netip"
	"net/url"
	"slices"
	"strings"
)

// GenerationMode names how `smt create` produces target DDL.
type GenerationMode string

const (
	// Auto selects Hybrid when migration roles are configured and
	// deterministic generation otherwise.
	Auto GenerationMode = "auto"
	// AI is whole-script mode: one model call writes the complete target
	// script, which is validated as a whole and rehearsed in scratch.
	AI GenerationMode = "ai"
	// Deterministic uses only SMT's Go renderer, with no model calls.
	Deterministic GenerationMode = "deterministic"
	// Hybrid lets the deterministic renderer write all the DDL it can and
	// asks the translator only for fragments at the gaps it refuses
	// (docs/hybrid-ai-migration-plan.md). It is experimental and follows
	// the AI rules: migration configuration, consent, scratch rehearsal
	// and no apply. It also needs rehearsal, so it has no draft.
	Hybrid GenerationMode = "hybrid"
)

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

// CheckApplyFlags rejects conflicting output requests without reading a
// configuration, resolving a credential or starting a migration.
func (s Selection) CheckApplyFlags() error {
	if s.Draft && (s.Apply || s.ApplySuggested) {
		return fmt.Errorf("--draft-only cannot be combined with --apply or --apply-suggested")
	}
	if s.ApplySuggested && s.Apply {
		return fmt.Errorf("--apply-suggested cannot be combined with --apply: unverified suggestions are for preview only")
	}
	return nil
}

// ResolveSelection is pure. Configured concerns migration generation only.
//
// Auto chooses Hybrid for configured roles and Deterministic otherwise.
// Only an explicit AI selection can opt into whole-script generation.
// Hybrid uses the same conflict checks as AI and cannot be a draft.
func ResolveSelection(s Selection) (GenerationMode, error) {
	valid := func(mode GenerationMode) bool {
		return mode == "" || mode == Auto || mode == AI || mode == Deterministic || mode == Hybrid
	}
	if !valid(s.ConfigMode) || !valid(s.Override) {
		return "", fmt.Errorf("generation must be auto, ai, deterministic or hybrid")
	}
	if err := s.CheckApplyFlags(); err != nil {
		return "", err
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
	if mode == "" || mode == Auto {
		mode = Deterministic
		if s.Configured {
			mode = Hybrid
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
	if mode == Hybrid && s.Draft {
		// A hybrid candidate exists only as a rendered program with fills,
		// which only native scratch renders and checks.
		return "", fmt.Errorf("hybrid generation requires scratch rehearsal. Use --generation ai for --draft-only")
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
