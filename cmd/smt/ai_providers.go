package main

import (
	"fmt"
	"strings"

	"github.com/johndauphine/smt/experimental/migration"
	"github.com/johndauphine/smt/internal/config"
	"github.com/johndauphine/smt/internal/secrets"
)

// describeMigrationRole works on caller-supplied provider metadata. It never
// loads the secrets file or uses APIKey. Network and credentials are acquired
// by the runner only after both routes and scratch prerequisites are checked.
func describeMigrationRole(directory *secrets.Config, role config.MigrationRole) (migration.ProviderRoute, error) {
	provider, selected, err := namedMigrationProvider(directory, role.Provider)
	if err != nil {
		return migration.ProviderRoute{}, err
	}
	kind := provider.EffectiveType(selected)
	switch kind {
	case "openai":
	case "anthropic":
		// Current Claude models cannot turn thinking off; reasoning maps to
		// output_config.effort, so "off" has nothing to select.
		if role.Reasoning == "off" {
			return migration.ProviderRoute{}, fmt.Errorf("this Anthropic route supports reasoning low, medium or high, not off")
		}
	case "lmstudio":
		if provider.BaseURL == "" || (role.Reasoning != "" && role.Reasoning != "off") {
			return migration.ProviderRoute{}, fmt.Errorf("this LM Studio route requires an explicit endpoint and supported reasoning setting")
		}
	default:
		return migration.ProviderRoute{}, fmt.Errorf("unsupported migration provider type")
	}
	route := migration.ProviderRoute{Model: provider.Model, Endpoint: provider.GetEffectiveBaseURL(kind), Kind: migration.HTTPModelKind(kind)}
	if _, _, err := migration.ProviderOrigin(route); err != nil {
		return migration.ProviderRoute{}, err
	}
	return route, nil
}

func namedMigrationProvider(directory *secrets.Config, alias string) (*secrets.Provider, string, error) {
	if directory == nil {
		return nil, "", fmt.Errorf("provider directory is unavailable")
	}
	if alias == "default" {
		alias = directory.AI.DefaultProvider
	}
	var selected string
	for name := range directory.AI.Providers {
		if strings.EqualFold(name, alias) {
			if selected != "" {
				return nil, "", fmt.Errorf("ambiguous migration provider alias")
			}
			selected = name
		}
	}
	provider := directory.AI.Providers[selected]
	if selected == "" || provider == nil || provider.Model == "" {
		return nil, "", fmt.Errorf("migration provider alias or explicit model not configured")
	}
	return provider, selected, nil
}
