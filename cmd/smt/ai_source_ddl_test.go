package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/johndauphine/smt/experimental/migration"
	"github.com/johndauphine/smt/internal/exitcodes"
)

func TestAIFileInputPreflight(t *testing.T) {
	for _, reason := range []string{"apply", "draft", "override", "deterministic", "live", "filters", "unsafe", "empty", "symlink", "overwrite", "state", "engine", "missing", "unprotected", "partial-trust", "hard-link", "source-type", "credential", "schema"} {
		t.Run(reason, func(t *testing.T) {
			f := newRuntimeFixture(t)
			sql := "CREATE TABLE events (id BIGINT PRIMARY KEY, cost NUMERIC(8,2) NULL);"
			input := filepath.Join(f.base, "schema.sql")
			cfg := "source: {type: mssql}\n" + runtimeAIConfig[strings.Index(runtimeAIConfig, "target:"):]
			var global []string
			options := f.createArgs()
			switch reason {
			case "live":
				cfg = runtimeAIConfig
			case "source-type":
				cfg = strings.TrimPrefix(cfg, "source: {type: mssql}\n")
			case "credential":
				cfg = strings.Replace(cfg, "type: mssql", "type: mssql, password: invalid", 1)
			case "schema":
				cfg = strings.Replace(cfg, "type: mssql", "type: mssql, schema: dbo", 1)
			case "unprotected", "partial-trust":
				trust, err := readOperatorLabs(f.trust)
				if err != nil {
					t.Fatal(err)
				}
				if reason == "unprotected" {
					trust.Metadata.Resource.Server = "omittedserver"
				} else {
					trust.Metadata.User = ""
				}
				data, err := json.Marshal(trust)
				if err != nil {
					t.Fatal(err)
				}
				privateFixtureFile(t, f.trust, data)
			case "filters":
				cfg += "migration: {include_tables: [events]}\n"
			case "apply":
				options = append(options, "--apply")
			case "draft":
				options = append(options, "--draft-only")
			case "deterministic":
				options = append(options, "--generation", "deterministic")
			case "override":
				options = append(options, "--source-schema", "dbo")
			case "unsafe":
				sql += " DROP TABLE events;"
			case "empty":
				sql = ""
			case "engine":
				cfg = strings.Replace(cfg, "type: mssql", "type: mysql", 1)
			case "overwrite":
				options[len(options)-1] = input
			case "state":
				global = []string{"--state-file", input}
			}
			if reason != "missing" {
				privateFixtureFile(t, input, []byte(sql))
			}
			if reason == "hard-link" {
				if err := os.Link(input, input+".alias"); err != nil {
					t.Fatal(err)
				}
				options[len(options)-1] = input + ".alias"
			}
			if reason == "symlink" {
				link := input + ".link"
				if err := os.Symlink(input, link); err != nil {
					t.Fatal(err)
				}
				input = link
			}
			privateFixtureFile(t, f.path, []byte(cfg))
			_, err := f.call(global, append(options, "--source-ddl", input))
			if exitCodeForError(err) != exitcodes.ConfigError || f.authCalls.Load() != 0 || f.labCalls.Load() != 0 || f.modelCalls.Load() != 0 {
				t.Fatalf("unsafe source reached dependencies: %v", err)
			}
			if reason != "missing" {
				if raw, e := os.ReadFile(input); e != nil || string(raw) != sql {
					t.Fatal("input changed")
				}
			}
		})
	}
}

// The injected scratch adapter is intentionally incapable of loading SQL.
// Valid input reaches attestation without reading a live metadata credential,
// and a non-native adapter still cannot execute or disclose the script.
func TestAIFileInputRequiresNativeLab(t *testing.T) {
	f := newRuntimeFixture(t)
	cfg := "source: {type: mssql}\n" + runtimeAIConfig[strings.Index(runtimeAIConfig, "target:"):]
	privateFixtureFile(t, f.path, []byte(cfg))
	labs, err := readOperatorLabs(f.trust)
	if err != nil {
		t.Fatal(err)
	}
	labs.Metadata = migration.MetadataTrust{}
	raw, err := json.Marshal(labs)
	if err != nil {
		t.Fatal(err)
	}
	privateFixtureFile(t, f.trust, raw)
	t.Setenv("SMT_STAGE5_TEST_META", "")
	f.io.source = func(migration.NativeMetadataOptions) (migration.CatalogReader, error) {
		t.Fatal("unexpected live source")
		return nil, nil
	}
	input := filepath.Join(f.base, "input.sql")
	privateFixtureFile(t, input, []byte("CREATE TABLE docks (id INT PRIMARY KEY)"))
	output, err := f.call(nil, f.createArgs("--source-ddl", input))
	if err == nil || !strings.Contains(output, "ddl_input_requires_native_source_rehearsal") || f.labCalls.Load() != 1 || f.modelCalls.Load() != 0 || f.openCalls.Load() != 0 {
		t.Fatal(err, output)
	}
}
