// This standalone Go host uses recorded synthetic evidence. Its only writes
// are the two example evidence directories requested on the command line.
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/johndauphine/smt/experimental/migration"
)

const createSQL = `CREATE TABLE "route" ("id" bigint NOT NULL);`
const testJSON = `{"cases":[{"id":"insert_route","steps":[{"op":"insert","table":"route","values":{"id":{"bind":"int64","value":"41"}}}]}]}`

type reply string

func (r reply) Generate(context.Context, migration.ModelRequest) (migration.ModelResponse, error) {
	return migration.ModelResponse{Content: string(r)}, nil
}

type sourceCatalog struct{}

func (sourceCatalog) ReadCatalog(context.Context) (migration.Catalog, error) {
	return migration.Catalog{
		Engine: "postgres", Provenance: "synthetic example", Description: createSQL,
		Tables: []migration.Table{{Name: "route", Columns: []string{"id"}}},
	}, nil
}

type scratch struct{}

func (scratch) Validate(ctx context.Context, req migration.ValidationRequest) (bool, error) {
	return (migration.DraftValidator{}).Validate(ctx, req)
}

func (scratch) Open(_ context.Context, req migration.ScratchRequest) (migration.ScratchSession, migration.Build, error) {
	if req.Side == migration.TargetSide && req.Script != createSQL {
		return nil, migration.Build{}, fmt.Errorf("unexpected synthetic target script")
	}
	return session{}, migration.Build{Fidelity: migration.FidelityPass, CatalogKey: "synthetic-routes-v1"}, nil
}

type session struct{}

func (session) Observe(_ context.Context, test migration.FrozenCase) ([]migration.StepObservation, error) {
	if len(test.Case.Steps) != 1 || test.Actions.Digest == "" {
		return nil, fmt.Errorf("expected one frozen write")
	}
	affected := int64(1)
	value := test.Case.Steps[0].Values["id"]
	return []migration.StepObservation{{
		Step: 1, Kind: migration.Accepted, Affected: &affected,
		Tables: []migration.TableSnapshot{{
			Table: "route", Rows: []map[string]migration.Value{{"id": {Kind: migration.Number, Text: value.Text}}},
		}},
	}}, nil
}

func (session) Close(context.Context) error { return nil }

func run(ctx context.Context, path string) (migration.Result, migration.Result, error) {
	artifacts, err := migration.NewFileArtifacts(path, nil)
	if err != nil {
		return migration.Result{}, migration.Result{}, err
	}
	first, err := migration.Plan(ctx, migration.Request{
		RunID: "go-example", SourceEngine: "postgres", TargetEngine: "postgres",
		Scope: migration.Scope{Required: []migration.Operation{migration.Insert}},
	}, migration.Dependencies{
		Source: sourceCatalog{}, TestAuthor: reply(testJSON), Translator: reply(createSQL),
		Scratch: scratch{}, Artifacts: artifacts,
	})
	if err != nil {
		return first, migration.Result{}, err
	}
	fresh, err := migration.Replay(ctx, "go-example-replay", first.Bundle, first.Digest,
		migration.ReplayDependencies{Scratch: scratch{}, Artifacts: artifacts})
	return first, fresh, err
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "Pass one private evidence directory.")
		os.Exit(1)
	}
	path, err := filepath.Abs(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	first, fresh, err := run(context.Background(), path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("%s %s %s\n", first.Bundle.Report.RunID, first.Bundle.Report.Outcome, first.Digest)
	fmt.Printf("%s %s %s\n", fresh.Bundle.Report.RunID, fresh.Bundle.Report.Outcome, fresh.Digest)
}
