package config

import (
	"bytes"
	"fmt"
	"regexp"
	"strings"

	"github.com/johndauphine/smt/internal/driver"
	"gopkg.in/yaml.v3"
)

// AIMigration contains routing configuration only. Credentials remain
// references until the configured runner completes preflight.
type AIMigration struct {
	TargetVersion      string                       `yaml:"target_version,omitempty"`
	Provider           string                       `yaml:"provider,omitempty"`
	Translator         MigrationRole                `yaml:"translator,omitempty"`
	TestAuthor         MigrationRole                `yaml:"test_author,omitempty"`
	MaxOutputTokens    int                          `yaml:"max_output_tokens,omitempty"`
	RequiredOperations []string                     `yaml:"required_operations,omitempty"`
	MaxAttempts        int                          `yaml:"max_attempts,omitempty"`
	MaxTestRepairs     int                          `yaml:"max_test_repairs,omitempty"`
	DDLPolicy          string                       `yaml:"ddl_policy,omitempty"`
	Scratch            ScratchReferences            `yaml:"scratch,omitempty"`
	Connections        map[string]ScratchConnection `yaml:"connections,omitempty"`
}

type MigrationRole struct {
	Provider  string `yaml:"provider,omitempty"`
	Reasoning string `yaml:"reasoning,omitempty"`
}

type ScratchReferences struct {
	Source string `yaml:"source,omitempty"`
	Target string `yaml:"target,omitempty"`
}

type ScratchConnection struct {
	Type     string `yaml:"type"`
	Host     string `yaml:"host"`
	Port     int    `yaml:"port,omitempty"`
	Database string `yaml:"database"`
	Schema   string `yaml:"schema,omitempty"`
	User     string `yaml:"user"`
	Password string `yaml:"password,omitempty"`
}

type GenerationIntent struct {
	Mode      string
	Migration *AIMigration
}

var migrationAlias = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
var scratchPasswordReference = regexp.MustCompile(`^\$\{(env:[A-Za-z_][A-Za-z0-9_]*|file:[^}\r\n]+)\}$`)

// InspectGeneration reads only local routing configuration. It does not
// expand secret templates, resolve provider aliases or apply global defaults.
func InspectGeneration(data []byte) (GenerationIntent, error) {
	var fields map[string]yaml.Node
	if err := yaml.Unmarshal(data, &fields); err != nil {
		// Routing errors may include arbitrary YAML or interpolated secrets.
		return GenerationIntent{}, fmt.Errorf("invalid migration configuration YAML")
	}
	var out GenerationIntent
	if node, ok := fields["schema_generation"]; ok {
		var mode struct {
			Mode string `yaml:"mode"`
		}
		if err := node.Decode(&mode); err != nil {
			return out, fmt.Errorf("invalid schema_generation mode")
		}
		out.Mode = mode.Mode
	}
	if node, ok := fields["ai_migration"]; ok {
		var cfg AIMigration
		if node.Kind != yaml.MappingNode {
			return out, fmt.Errorf("ai_migration must be a nonempty mapping")
		}
		// Node.Decode does not apply KnownFields. Decode only this subtree with
		// the same strict schema used for complete configuration.
		raw, err := yaml.Marshal(&node)
		if err != nil {
			return out, fmt.Errorf("invalid ai_migration mapping")
		}
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true)
		if err := dec.Decode(&cfg); err != nil {
			return out, fmt.Errorf("invalid ai_migration fields or values")
		}
		if err := cfg.Validate(); err != nil {
			return out, err
		}
		out.Migration = &cfg
	}
	return out, nil
}

// InspectCreateGeneration retains legacy templates in YAML positions that
// parse only after expansion, such as unquoted values in a flow mapping.
// Substitutes carry no credentials and cannot enroll a migration in AI.
func InspectCreateGeneration(data []byte) (GenerationIntent, error) {
	intent, err := InspectGeneration(data)
	if err == nil {
		return intent, nil
	}
	const placeholder = "smt_legacy_template_placeholder"
	masked := yamlTemplatePattern.ReplaceAll(data, []byte(placeholder))
	if bytes.Equal(masked, data) {
		return intent, err
	}
	safe, maskedErr := InspectGeneration(masked)
	if maskedErr != nil || safe.Migration != nil {
		return intent, err
	}
	if strings.Contains(safe.Mode, placeholder) {
		safe.Mode = driver.SchemaGenerationDeterministic
	}
	return safe, nil
}

func (c AIMigration) Validate() error {
	roles := []MigrationRole{c.Translator, c.TestAuthor}
	hasAlias := false
	for _, name := range []string{c.Provider, c.Translator.Provider, c.TestAuthor.Provider} {
		if name != "" {
			if !migrationAlias.MatchString(name) {
				return fmt.Errorf("invalid ai_migration provider alias")
			}
			hasAlias = true
		}
	}
	if !hasAlias {
		return fmt.Errorf("ai_migration requires an explicit provider alias")
	}
	for _, role := range roles {
		switch role.Reasoning {
		case "", "off", "low", "medium", "high":
		default:
			return fmt.Errorf("invalid ai_migration reasoning setting")
		}
	}
	if c.MaxAttempts < 0 || c.MaxAttempts > 10 || c.MaxTestRepairs < 0 || c.MaxTestRepairs > 2 || c.MaxOutputTokens < 0 || c.MaxOutputTokens > 131072 {
		return fmt.Errorf("ai_migration model budget is out of bounds")
	}
	if c.RequiredOperations != nil {
		if len(c.RequiredOperations) < 1 || len(c.RequiredOperations) > 3 {
			return fmt.Errorf("ai_migration required_operations must list insert, update or delete")
		}
		seen := make(map[string]bool)
		for _, op := range c.RequiredOperations {
			if (op != "insert" && op != "update" && op != "delete") || seen[op] {
				return fmt.Errorf("ai_migration required_operations must contain distinct supported operations")
			}
			seen[op] = true
		}
	}
	switch c.DDLPolicy {
	case "", "plain":
	case "local_row_expression":
		return fmt.Errorf("ai_migration routine execution capability is unavailable")
	default:
		return fmt.Errorf("unknown ai_migration DDL policy")
	}
	for name, conn := range c.Connections {
		if !migrationAlias.MatchString(name) || !isValidDriverType(conn.Type) || conn.Host == "" ||
			conn.Database == "" || conn.Port < 0 || conn.Port > 65535 ||
			(conn.Password != "" && !scratchPasswordReference.MatchString(conn.Password)) {
			return fmt.Errorf("invalid ai_migration scratch connection or password reference")
		}
	}
	for _, name := range []string{c.Scratch.Source, c.Scratch.Target} {
		if name != "" && len(c.Connections) > 0 {
			if _, exists := c.Connections[name]; !exists {
				return fmt.Errorf("ai_migration scratch reference does not name a connection")
			}
		}
	}
	if c.Scratch.Source != "" && c.Scratch.Source == c.Scratch.Target {
		return fmt.Errorf("ai_migration scratch roles must use separate connection entries")
	}
	return nil
}

func (c AIMigration) Roles() (MigrationRole, MigrationRole) {
	translator, tester := c.Translator, c.TestAuthor
	shared := c.Provider
	if shared == "" {
		shared = translator.Provider
		if shared == "" {
			shared = tester.Provider
		}
	}
	if translator.Provider == "" {
		translator.Provider = shared
	}
	if tester.Provider == "" {
		tester.Provider = shared
	}
	return translator, tester
}

// RawAIConfig reads the AI-selected CLI input without secrets, engine access,
// legacy global defaults, or password expansion. Only a later admitted
// runner may construct clients.
func RawAIConfig(data []byte) (*Config, error) {
	return rawAIConfig(data, false)
}

// RawAIFileConfig permits only a dialect descriptor for a source file. A
// live database, table filter or implicit dialect would make the input unclear.
func RawAIFileConfig(data []byte) (*Config, error) {
	return rawAIConfig(data, true)
}

func rawAIConfig(data []byte, sourceFile bool) (*Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("invalid configuration for AI generation")
	}
	if sourceFile && (cfg.Source.Type == "" || cfg.Source != (SourceConfig{Type: cfg.Source.Type}) ||
		len(cfg.Migration.IncludeTables)+len(cfg.Migration.ExcludeTables) != 0) {
		return nil, fmt.Errorf("source DDL requires only source.type and no live source or table filters")
	}
	if cfg.Source.Type == "" {
		cfg.Source.Type = "mssql"
	}
	if cfg.Target.Type == "" {
		cfg.Target.Type = "postgres"
	}
	cfg.Source.Type = driver.Canonicalize(cfg.Source.Type)
	cfg.Target.Type = driver.Canonicalize(cfg.Target.Type)
	if !sourceFile && (cfg.Source.Host == "" || cfg.Source.Database == "") || !isValidDriverType(cfg.Source.Type) ||
		!isValidDriverType(cfg.Target.Type) || cfg.AIMigration == nil {
		return nil, fmt.Errorf("AI generation requires a source and supported engine pair")
	}
	for _, fields := range [][]string{
		{cfg.Source.Type, cfg.Source.Host, cfg.Source.Database, cfg.Source.Schema},
		{cfg.Target.Type, cfg.Target.Host, cfg.Target.Database, cfg.Target.Schema},
	} {
		for _, field := range fields {
			if strings.Contains(field, "${") {
				return nil, fmt.Errorf("preflight engine identities must be configured expressly")
			}
		}
	}
	for _, check := range []struct {
		name   string
		values []string
	}{{"include_tables", cfg.Migration.IncludeTables}, {"exclude_tables", cfg.Migration.ExcludeTables}} {
		if err := validateTableGlobs(check.name, check.values); err != nil {
			return nil, fmt.Errorf("invalid AI migration table selection")
		}
	}
	return &cfg, cfg.AIMigration.Validate()
}

// preserveAIReferences removes only the AI migration block from legacy
// template expansion. Its validated raw form is restored after decoding.
func preserveAIReferences(data []byte) ([]byte, *AIMigration, error) {
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil || len(document.Content) != 1 ||
		document.Content[0].Kind != yaml.MappingNode {
		return data, nil, nil // leave legacy diagnostics to the existing loader
	}
	var fields map[string]yaml.Node
	if err := document.Content[0].Decode(&fields); err != nil {
		return data, nil, nil
	}
	if _, present := fields["ai_migration"]; !present {
		return data, nil, nil
	}
	intent, err := InspectGeneration(data)
	if err != nil {
		return nil, nil, err
	}
	fields["ai_migration"] = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!null", Value: "null"}
	raw, err := yaml.Marshal(fields)
	return raw, intent.Migration, err
}

// ReadProfileInput preserves unresolved references for AI-aware profiles.
// Legacy profiles retain their established resolved serialization behavior.
func ReadProfileInput(path string) (*Config, []byte, error) {
	raw, err := ReadFile(path, LoadOptions{})
	if err != nil {
		return nil, nil, err
	}
	intent, err := InspectCreateGeneration(raw)
	if err != nil {
		return nil, nil, err
	}
	if intent.Migration != nil {
		cfg, err := RawAIConfig(raw)
		return cfg, raw, err
	}
	cfg, err := LoadBytes(raw)
	if err != nil {
		return nil, nil, err
	}
	data, err := yaml.Marshal(cfg)
	return cfg, data, err
}
