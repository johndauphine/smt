package migration

import (
	"strings"
	"testing"
)

func TestSuggestedPreviewSelection(t *testing.T) {
	s := Selection{Override: Deterministic, ApplySuggested: true}
	if mode, err := ResolveSelection(s); err != nil || mode != Deterministic {
		t.Fatalf("preview refused: %q, %v", mode, err)
	}
	s.Apply = true
	if _, err := ResolveSelection(s); err == nil || !strings.Contains(err.Error(), "--apply-suggested cannot be combined with --apply") {
		t.Fatalf("application of suggestions allowed: %v", err)
	}
}

// Configured auto and explicit hybrid requests share the same safety gates.
func TestResolveSelectionHybrid(t *testing.T) {
	for _, tt := range []struct {
		name    string
		sel     Selection
		wantErr string
	}{
		{"override", Selection{Override: Hybrid, Configured: true}, ""},
		{"automatic draft", Selection{Configured: true, Draft: true}, "--generation ai"},
		{"automatic apply", Selection{Configured: true, Apply: true}, "conflicts"},
		{"config mode", Selection{ConfigMode: Hybrid, Configured: true}, ""},
		{"override beats deterministic config", Selection{ConfigMode: Deterministic, Override: Hybrid, Configured: true}, ""},
		{"override beats ai config", Selection{ConfigMode: AI, Override: Hybrid, Configured: true}, ""},
		{"with allow-cloud", Selection{Override: Hybrid, Configured: true, AllowCloud: true}, ""},
		{"unconfigured", Selection{Override: Hybrid}, "requires ai_migration"},
		{"with conflicting apply", Selection{Override: Hybrid, Configured: true, Apply: true}, "conflicts"},
		{"with lossy fallback", Selection{Override: Hybrid, Configured: true, LossyFallback: true}, "conflicts"},
		{"with draft", Selection{Override: Hybrid, Configured: true, Draft: true}, "requires scratch rehearsal"},
		{"with verify", Selection{Override: Hybrid, Configured: true, Verify: true}, "--verify requires deterministic"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mode, err := ResolveSelection(tt.sel)
			if tt.wantErr != "" {
				// The --verify refusal returns the resolved mode with its
				// error; every other refusal returns no mode.
				if err == nil || mode == Hybrid && !tt.sel.Verify || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %q, %v", tt.wantErr, mode, err)
				}
				return
			}
			if err != nil || mode != Hybrid {
				t.Fatalf("want hybrid, got %q, %v", mode, err)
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
	if err == nil || !strings.Contains(err.Error(), "must be auto, ai, deterministic or hybrid") {
		t.Fatalf("upper-case HYBRID: want unknown-mode error, got %v", err)
	}
}

func TestResolveSelectionDefaultsAndOverrides(t *testing.T) {
	for _, tt := range []struct {
		name    string
		sel     Selection
		want    GenerationMode
		wantErr string
	}{
		{"auto unconfigured", Selection{}, Deterministic, ""},
		{"auto configured", Selection{Configured: true}, Hybrid, ""},
		{"explicit auto configured", Selection{ConfigMode: Auto, Configured: true}, Hybrid, ""},
		{"override auto", Selection{ConfigMode: AI, Override: Auto, Configured: true}, Hybrid, ""},
		{"whole-script pin", Selection{ConfigMode: AI, Configured: true, Draft: true}, AI, ""},
		{"auto TUI", Selection{Configured: true, InteractiveUI: true}, Deterministic, ""},
		{"explicit deterministic", Selection{ConfigMode: Deterministic, Configured: true}, Deterministic, ""},
		{"override deterministic", Selection{ConfigMode: AI, Override: Deterministic, Configured: true}, Deterministic, ""},
		{"explicit ai", Selection{Override: AI, Configured: true}, AI, ""},
		{"ai unconfigured", Selection{Override: AI}, "", "requires ai_migration"},
		{"ai with apply", Selection{Override: AI, Configured: true, Apply: true}, "", "conflicts"},
		{"deterministic draft", Selection{Override: Deterministic, Draft: true}, "", "require AI"},
		{"unknown mode", Selection{Override: "fast"}, "", "must be auto, ai, deterministic or hybrid"},
		{"draft with apply", Selection{Draft: true, Apply: true}, "", "cannot be combined"},
		{"tui ai config", Selection{ConfigMode: AI, Configured: true, InteractiveUI: true}, Deterministic, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mode, err := ResolveSelection(tt.sel)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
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
		"auto resolves to hybrid": func(s *Selection) { s.Override = "" },
		"explicit ai":             func(s *Selection) { s.Override = AI },
		"hybrid":                  func(s *Selection) { s.Override = Hybrid },
		"tui":                     func(s *Selection) { s.InteractiveUI = true },
		"draft":                   func(s *Selection) { s.Draft = true },
		"apply":                   func(s *Selection) { s.Apply = true },
		"apply suggested":         func(s *Selection) { s.ApplySuggested = true },
		"no migration roles":      func(s *Selection) { s.Configured = false },
		"legacy ai review":        func(s *Selection) { s.LegacyAI = true },
		"opt-in fidelity":         func(s *Selection) { s.NonLegacyFidelity = true },
		"lossy unknown types":     func(s *Selection) { s.LossyFallback = true },
	}
	for name, edit := range refused {
		s := base
		edit(&s)
		if mode, err := ResolveSelection(s); err == nil {
			t.Errorf("%s: resolved to %q", name, mode)
		}
	}
}
