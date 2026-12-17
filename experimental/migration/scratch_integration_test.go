//go:build smt_scratch_integration

package migration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/netip"
	"os"
	"strings"
	"testing"
)

type acceptanceScratchPair struct {
	Name            string
	Trust           nativeScratchConfig
	Identity        bool
	Script          string
	TargetOverrides []NameBinding
}

// This opt-in suite is for disposable, loopback-bound, independently
// provisioned labs only. It deliberately shares the shipping connector gate.
// Never load the legacy profile, secrets store or CRM databases here.
func TestNativeScratchAcceptance(t *testing.T) {
	if !liveScratchReviewed {
		t.Skip("native scratch awaits execution review")
	}
	path := os.Getenv("SMT_AI_SCRATCH_ACCEPTANCE_MANIFEST")
	if path == "" {
		t.Skip("requires an explicit synthetic scratch manifest")
	}
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > 1<<20 {
		t.Fatal("use a regular private synthetic scratch manifest under 1 MiB")
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	decoder := json.NewDecoder(io.LimitReader(file, 1<<20))
	decoder.DisallowUnknownFields()
	var pairs []acceptanceScratchPair
	if decoder.Decode(&pairs) != nil || decoder.Decode(new(any)) != io.EOF || len(pairs) < 1 || len(pairs) > 9 {
		t.Fatal("invalid acceptance pair manifest")
	}
	for _, entry := range pairs {
		t.Run(entry.Name, func(t *testing.T) {
			for _, slot := range []scratchSlotTrust{entry.Trust.Source, entry.Trust.Target} {
				address, err := netip.ParseAddrPort(slot.Route.Address)
				if err != nil || !address.Addr().IsLoopback() {
					t.Fatal("synthetic acceptance requires loopback-only trusted lab routes")
				}
			}
			factory, err := newNativeScratch(entry.Trust)
			if err != nil {
				t.Fatal(err)
			}
			pair, err := factory.attest(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			leased, err := factory.lease(t.Context(), factory.source)
			if err != nil {
				t.Fatal(err)
			}
			src := entry.Trust.Source
			pub, settings, err := (NativeCatalog{Query: leased.builder.Conn, Engine: src.Resource.Engine, VisibilityAttested: true}).Environment(t.Context())
			closeErr := leased.Close(context.WithoutCancel(t.Context()))
			if err != nil || closeErr != nil {
				t.Fatalf("synthetic source profile or cleanup failed: %v / %v", err, closeErr)
			}
			catalog := syntheticRoutes(src.Resource.Engine, src.Namespace, entry.Identity)
			catalog.Profile, catalog.Settings = pub, settings
			catalog.Profile.Namespace = src.Namespace
			catalog.Description = describeCatalog(catalog)
			target := entry.Trust.Target.Resource.Engine
			probes := nativeRoutesCases
			if !entry.Identity {
				probes = `{"cases":[{"id":"ordinary_pair","steps":[{"op":"insert","table":"route","values":{"routeid":{"bind":"int64","value":"41"}}},
					{"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"stopno":1,"cost":12.345}}]}]}`
			}
			request := Request{RunID: strings.ReplaceAll(entry.Name, "-", "_"), SourceEngine: src.Resource.Engine, TargetEngine: target,
				TargetProfile: EngineProfile{Engine: target, Version: entry.Trust.Target.Version}, TargetOverrides: entry.TargetOverrides,
				Scope: Scope{Required: []Operation{Insert}}, MaxAttempts: 1,
				Preflight: &Preflight{Translator: ProviderRoute{Model: "recorded", Endpoint: "http://127.0.0.1"},
					TestAuthor:    ProviderRoute{Model: "recorded", Endpoint: "http://127.0.0.1"},
					SourceScratch: pair.Source, TargetScratch: pair.Target}}
			result, err := Plan(t.Context(), request, Dependencies{
				Source: scratchFixtureCatalog{catalog}, Scratch: factory, Artifacts: &MemoryArtifacts{},
				TestAuthor: scratchFixtureModel(func(ModelRequest) (string, error) { return probes, nil }),
				Translator: scratchFixtureModel(func(r ModelRequest) (string, error) {
					if r.Correction != nil {
						return "", fmt.Errorf("fixture expected one proposal")
					}
					return entry.Script, nil
				}),
			})
			if err != nil || result.Bundle.Report.Outcome != VerifiedForSuite {
				t.Fatalf("native synthetic acceptance failed: %s %v", result.Bundle.Report.Outcome, err)
			}
		})
	}
}
