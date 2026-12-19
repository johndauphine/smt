package migration

import (
	"errors"
	"strings"
	"testing"
)

// TestResolveSelectionRefusesHybrid pins phase 0 of the hybrid plan: the
// mode name is recognised, but every route to it fails with the typed
// ErrHybridUnavailable before any configured or conflict check runs.
func TestResolveSelectionRefusesHybrid(t *testing.T) {
	for _, tt := range []struct {
		name string
		sel  Selection
	}{
		{"override", Selection{Override: Hybrid, Configured: true}},
		{"config mode", Selection{ConfigMode: Hybrid, Configured: true}},
		{"override beats deterministic config", Selection{ConfigMode: Deterministic, Override: Hybrid, Configured: true}},
		// Hybrid must not fall through to the "requires ai_migration"
		// error: the mode itself is the problem, not the configuration.
		{"unconfigured", Selection{Override: Hybrid}},
		// Likewise it must not report an apply or fidelity conflict that
		// the operator could fix without hybrid becoming available.
		{"with conflicting apply", Selection{Override: Hybrid, Configured: true, Apply: true}},
		{"with draft", Selection{Override: Hybrid, Configured: true, Draft: true}},
		{"override beats ai config", Selection{ConfigMode: AI, Override: Hybrid, Configured: true}},
		{"with allow-cloud", Selection{Override: Hybrid, Configured: true, AllowCloud: true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mode, err := ResolveSelection(tt.sel)
			if !errors.Is(err, ErrHybridUnavailable) || mode != "" {
				t.Fatalf("want ErrHybridUnavailable and no mode, got %q, %v", mode, err)
			}
		})
	}
}

// TestResolveSelectionHybridInTUI keeps the TUI deterministic. An explicit
// hybrid override is refused like an explicit AI override, while a hybrid
// configuration falls back to deterministic exactly as an AI one does.
func TestResolveSelectionHybridInTUI(t *testing.T) {
	_, err := ResolveSelection(Selection{Override: Hybrid, Configured: true, InteractiveUI: true})
	if err == nil || !strings.Contains(err.Error(), "unavailable in the TUI") {
		t.Fatalf("TUI hybrid override: want TUI refusal, got %v", err)
	}
	mode, err := ResolveSelection(Selection{ConfigMode: Hybrid, Configured: true, InteractiveUI: true})
	if err != nil || mode != Deterministic {
		t.Fatalf("TUI hybrid config: want deterministic, got %q, %v", mode, err)
	}
	_, err = ResolveSelection(Selection{ConfigMode: Hybrid, Override: AI, Configured: true, InteractiveUI: true})
	if err == nil || !strings.Contains(err.Error(), "unavailable in the TUI") {
		t.Fatalf("TUI hybrid config with AI override: want TUI refusal, got %v", err)
	}
}

// TestResolveSelectionHybridConfigOverridden keeps the existing rule that an
// explicit CLI override wins over the configured mode, for a hybrid pin just
// as for an AI or deterministic one. Mode names stay case-sensitive.
func TestResolveSelectionHybridConfigOverridden(t *testing.T) {
	for _, tt := range []struct {
		override GenerationMode
		want     GenerationMode
	}{
		{Deterministic, Deterministic},
		{AI, AI},
	} {
		mode, err := ResolveSelection(Selection{ConfigMode: Hybrid, Override: tt.override, Configured: true})
		if err != nil || mode != tt.want {
			t.Fatalf("hybrid config, %q override: want %q, got %q, %v", tt.override, tt.want, mode, err)
		}
	}
	_, err := ResolveSelection(Selection{Override: "HYBRID", Configured: true})
	if err == nil || errors.Is(err, ErrHybridUnavailable) || !strings.Contains(err.Error(), "must be auto, ai, or deterministic") {
		t.Fatalf("upper-case HYBRID: want unknown-mode error, got %v", err)
	}
}

// TestResolveSelectionExistingModesUnchanged records the behaviour of the
// existing modes, so adding Hybrid provably changes none of them.
func TestResolveSelectionExistingModesUnchanged(t *testing.T) {
	for _, tt := range []struct {
		name    string
		sel     Selection
		want    GenerationMode
		wantErr string
	}{
		{"auto unconfigured", Selection{}, Deterministic, ""},
		{"auto configured", Selection{Configured: true}, AI, ""},
		{"explicit auto configured", Selection{ConfigMode: Auto, Configured: true}, AI, ""},
		{"explicit deterministic", Selection{ConfigMode: Deterministic, Configured: true}, Deterministic, ""},
		{"override deterministic", Selection{ConfigMode: AI, Override: Deterministic, Configured: true}, Deterministic, ""},
		{"explicit ai", Selection{Override: AI, Configured: true}, AI, ""},
		{"ai unconfigured", Selection{Override: AI}, "", "requires ai_migration"},
		{"ai with apply", Selection{Override: AI, Configured: true, Apply: true}, "", "conflicts"},
		{"deterministic draft", Selection{Override: Deterministic, Draft: true}, "", "require AI"},
		{"unknown mode", Selection{Override: "fast"}, "", "must be auto, ai, or deterministic"},
		{"draft with apply", Selection{Draft: true, Apply: true}, "", "cannot be combined"},
		{"tui ai config", Selection{ConfigMode: AI, Configured: true, InteractiveUI: true}, Deterministic, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mode, err := ResolveSelection(tt.sel)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) || errors.Is(err, ErrHybridUnavailable) {
					t.Fatalf("want error containing %q, got %q, %v", tt.wantErr, mode, err)
				}
				return
			}
			if err != nil || mode != tt.want {
				t.Fatalf("want %q, got %q, %v", tt.want, mode, err)
			}
		})
	}
}

// --verify rehearses the deterministic renderer's output: it needs that
// mode, a configured test author and labs, and it never applies. Unlike
// plain deterministic generation it may disclose to a remote test author.
func TestResolveSelectionVerify(t *testing.T) {
	base := Selection{Override: Deterministic, Configured: true, Verify: true}
	if mode, err := ResolveSelection(base); err != nil || mode != Deterministic {
		t.Fatalf("verify = %q, %v", mode, err)
	}
	cloud := base
	cloud.AllowCloud = true
	if _, err := ResolveSelection(cloud); err != nil {
		t.Fatalf("verify with a remote test author refused: %v", err)
	}
	refused := map[string]func(*Selection){
		"auto resolves to ai": func(s *Selection) { s.Override = "" },
		"explicit ai":         func(s *Selection) { s.Override = AI },
		"hybrid":              func(s *Selection) { s.Override = Hybrid },
		"tui":                 func(s *Selection) { s.InteractiveUI = true },
		"draft":               func(s *Selection) { s.Draft = true },
		"apply":               func(s *Selection) { s.Apply = true },
		"apply suggested":     func(s *Selection) { s.ApplySuggested = true },
		"no migration roles":  func(s *Selection) { s.Configured = false },
		"legacy ai review":    func(s *Selection) { s.LegacyAI = true },
		"opt-in fidelity":     func(s *Selection) { s.NonLegacyFidelity = true },
		"lossy unknown types": func(s *Selection) { s.LossyFallback = true },
	}
	for name, edit := range refused {
		s := base
		edit(&s)
		if mode, err := ResolveSelection(s); err == nil {
			t.Errorf("%s: resolved to %q", name, mode)
		}
	}
}
