package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/urfave/cli/v2"

	"github.com/johndauphine/smt/internal/config"
	"github.com/johndauphine/smt/internal/ddl"
	"github.com/johndauphine/smt/internal/exitcodes"
	"github.com/johndauphine/smt/internal/fidelity"
	"github.com/johndauphine/smt/internal/orchestrator"
)

// createCommand defines `smt create`: extract the source schema and apply
// it to the target as CREATE TABLE / index / FK / check DDL when --apply is
// set. By default it writes target-dialect SQL for review without requiring
// a target connection.
func createCommand() *cli.Command {
	command := createCommandWith(nil)
	command.Action = runCreate
	return command
}

func runCreate(c *cli.Context) error { return runCreateWith(c, nil) }

func createCommandWith(backend *aiCreateBackend) *cli.Command {
	return &cli.Command{
		Name:  "create",
		Usage: "Extract source schema and generate matching target DDL",
		Flags: []cli.Flag{
			fidelityFlag(),
			labTrustFlag(), evidenceKeyFlag(), dataDirFlag(),
			&cli.StringFlag{Name: "generation", Usage: "Choose auto, ai (whole script), deterministic, or hybrid. Auto uses experimental hybrid with migration roles and deterministic otherwise"},
			&cli.StringFlag{Name: "source-ddl", Usage: "Read a source SQL file for scratch rehearsal with --generation ai"},
			&cli.BoolFlag{Name: "draft-only", Usage: "Prepare an inert draft without rehearsal with --generation ai"},
			&cli.BoolFlag{Name: "allow-cloud", Usage: "Permit this run to disclose selected schema to the configured remote migration roles"},
			&cli.BoolFlag{Name: "verify", Usage: "[experimental] Rehearse the deterministic renderer's output in attested scratch labs against an AI-written test suite; never applies"},
			&cli.BoolFlag{Name: "deterministic-ui", Hidden: true},
			&cli.BoolFlag{Name: "apply", Usage: "Execute generated DDL against the target (default: emit SQL for review)"},
			&cli.StringFlag{Name: "out", Aliases: []string{"o"}, Value: "schema.sql", Usage: "Output file for deterministic preview or optional export of verified AI SQL"},
			&cli.StringFlag{Name: "source-schema", Usage: "Override source schema from config"},
			&cli.StringFlag{Name: "target-schema", Usage: "Override target schema from config"},
			&cli.BoolFlag{Name: "apply-suggested", Usage: "[experimental] [deprecated] Include marked AI expression suggestions for preview only. Incompatible with --apply. Use --generation hybrid for scratch verification."},
		},
		Action: func(c *cli.Context) error { return runCreateWith(c, backend) },
	}
}

func runDeterministicCreate(c *cli.Context, cfg *config.Config, profileName, configPath string) error {
	if c.IsSet("source-schema") {
		cfg.Source.Schema = c.String("source-schema")
	}
	if c.IsSet("target-schema") {
		cfg.Target.Schema = c.String("target-schema")
	}
	profile, err := fidelity.ParseProfile(cfg.SchemaGeneration.FidelityProfile)
	if err != nil {
		return err
	}
	if c.Bool("apply-suggested") && profile != fidelity.Legacy {
		return fmt.Errorf("--apply-suggested cannot be combined with opt-in fidelity: executable SQL must remain deterministic")
	}

	if !c.Bool("apply") {
		if err := validateCreateSupport(cfg); err != nil {
			return err
		}
		orch, err := orchestrator.NewWithOptions(cfg, orchestrator.Options{
			StateFile:      c.String("state-file"),
			SourceOnly:     true,
			ApplySuggested: c.Bool("apply-suggested"),
		})
		if err != nil {
			return err
		}
		defer orch.Close()
		orch.SetRunContext(profileName, configPath)

		ctx, cancel := withSignalCancel(context.Background(), c.Duration("shutdown-timeout"))
		defer cancel()

		out := c.String("out")
		plan, runID, err := orch.GenerateDDL(ctx, out)
		if err != nil {
			return err
		}
		fmt.Printf("%d statement(s) written to %s for review.\n", len(plan.Statements), out)
		fmt.Printf("Run artifact: %s/runs/%s/ddl/schema.sql\n", cfg.Migration.DataDir, runID)
		if c.Bool("apply-suggested") {
			fmt.Println("Preview only. Review any marked AI suggestions manually.")
		} else {
			fmt.Println("Run again with --apply to execute against the target.")
		}
		return nil
	}

	if err := validateCreateSupport(cfg); err != nil {
		return err
	}
	orch, err := orchestrator.NewWithOptions(cfg, orchestrator.Options{
		StateFile: c.String("state-file"),
	})
	if err != nil {
		return err
	}
	defer orch.Close()
	orch.SetRunContext(profileName, configPath)

	ctx, cancel := withSignalCancel(context.Background(), c.Duration("shutdown-timeout"))
	defer cancel()

	return orch.Run(ctx)
}

// validateCreateSupport probes renderer constructibility before connecting
// to the source, so an unsupported target type fails fast. Mode validation
// lives in config.validate(), which runs at load — not duplicated here.
func validateCreateSupport(cfg *config.Config) error {
	if _, err := ddl.NewRenderer(cfg.Target.Type, cfg.Target.Schema, cfg.SchemaGeneration.UnknownTypePolicy); err != nil {
		return err
	}
	return nil
}

// healthCheckCommand defines `smt health-check`: open both connections,
// ping each, and report. No DDL runs.
func healthCheckCommand() *cli.Command {
	return &cli.Command{
		Name:   "health-check",
		Usage:  "Test database connections",
		Action: runHealthCheck,
	}
}

func runHealthCheck(c *cli.Context) error {
	cfg, _, _, err := loadConfig(c)
	if err != nil {
		return err
	}
	orch, err := orchestrator.NewWithOptions(cfg, orchestrator.Options{
		StateFile:  c.String("state-file"),
		SourceOnly: !cfg.HasTargetConnection(),
	})
	if err != nil {
		return err
	}
	defer orch.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	r, err := orch.HealthCheck(ctx)
	if err != nil {
		return err
	}

	printHealth(r)
	if !r.Healthy {
		return fmt.Errorf("health check failed")
	}
	return nil
}

func printHealth(r *orchestrator.HealthCheckResult) {
	fmt.Printf("\nSource (%s): %s (%dms)\n", r.SourceDBType, statusWord(r.SourceConnected), r.SourceLatencyMs)
	if r.SourceError != "" {
		fmt.Printf("  Error: %s\n", r.SourceError)
	}
	if r.SourceConnected && r.SourceTableCount > 0 {
		fmt.Printf("  Tables: %d\n", r.SourceTableCount)
	}
	if !r.TargetConfigured {
		fmt.Printf("Target (%s): CONNECTION NOT CONFIGURED\n", r.TargetDBType)
		fmt.Printf("\nOverall: %s\n", healthWord(r.Healthy))
		return
	}
	fmt.Printf("Target (%s): %s (%dms)\n", r.TargetDBType, statusWord(r.TargetConnected), r.TargetLatencyMs)
	if r.TargetError != "" {
		fmt.Printf("  Error: %s\n", r.TargetError)
	}
	fmt.Printf("\nOverall: %s\n", healthWord(r.Healthy))
}

func statusWord(ok bool) string {
	if ok {
		return "OK"
	}
	return "FAILED"
}

func healthWord(ok bool) string {
	if ok {
		return "HEALTHY"
	}
	return "UNHEALTHY"
}

// historyCommand defines `smt history`: list past runs, or detail one with --run.
func historyCommand() *cli.Command {
	return &cli.Command{
		Name:  "history",
		Usage: "List previous schema operations",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "run", Usage: "Show details for a specific run ID"},
		},
		Action: runHistory,
	}
}

func runHistory(c *cli.Context) error {
	cfg, _, _, err := loadConfig(c)
	if err != nil {
		return err
	}
	orch, err := orchestrator.NewWithOptions(cfg, orchestrator.Options{
		StateFile:  c.String("state-file"),
		SourceOnly: true,
	})
	if err != nil {
		return err
	}
	defer orch.Close()

	if id := c.String("run"); id != "" {
		return orch.ShowRunDetails(os.Stdout, id)
	}
	return orch.ShowHistory(os.Stdout)
}

// withSignalCancel returns a derived context that is cancelled when the
// process receives SIGINT or SIGTERM. After timeout from cancellation,
// the process is force-exited.
func withSignalCancel(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case <-sigCh:
			fmt.Fprintln(os.Stderr, "\nReceived signal, shutting down...")
			cancel()
			time.AfterFunc(timeout, func() {
				fmt.Fprintln(os.Stderr, "Shutdown timeout reached; forcing exit.")
				os.Exit(exitcodes.Cancelled)
			})
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}
