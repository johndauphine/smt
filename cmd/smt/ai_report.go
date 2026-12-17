package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"

	"github.com/google/uuid"
	"github.com/johndauphine/smt/experimental/migration"
	"github.com/johndauphine/smt/internal/exitcodes"
	"github.com/urfave/cli/v2"
)

const maxBundleBytes = 32 << 20

var aiRunID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func aiCommand(replay *migration.ReplayDependencies) *cli.Command {
	flags := func() []cli.Flag {
		return []cli.Flag{
			&cli.StringFlag{Name: "run", Usage: "Saved AI run ID in the local data directory"},
			&cli.StringFlag{Name: "data-dir", Usage: "Local state directory (defaults to ~/.smt)"},
			&cli.StringFlag{Name: "bundle", Usage: "Path to a local AI evidence bundle"},
		}
	}
	return &cli.Command{Name: "ai", Usage: "Read or replay experimental migration evidence", Subcommands: []*cli.Command{
		{Name: "report", Flags: flags(), Action: func(c *cli.Context) error {
			b, err := readAIBundle(c)
			if err != nil {
				return err
			}
			writeAIReport(c.App.Writer, b.Report)
			return nil
		}},
		{Name: "replay", Flags: append(flags(), &cli.StringFlag{Name: "digest", Usage: "Trusted SHA-256 of the original bundle", Required: true}),
			Action: func(c *cli.Context) error {
				if replay == nil {
					return configError("AI scratch replay is disabled in this build pending review")
				}
				b, err := readAIBundle(c)
				if err != nil {
					return err
				}
				ctx, cancel := withSignalCancel(c.Context, c.Duration("shutdown-timeout"))
				defer cancel()
				result, err := migration.Replay(ctx, uuid.NewString(), b, c.String("digest"), *replay)
				if err != nil {
					return err
				}
				writeAIReport(c.App.Writer, result.Bundle.Report)
				if result.Bundle.Report.Outcome != migration.VerifiedForSuite {
					return exitcodes.NewExitError(fmt.Errorf("replay did not verify the declared scope"), exitcodes.ValidationError)
				}
				return nil
			}},
	}}
}

func readAIBundle(c *cli.Context) (migration.Bundle, error) {
	var bundle migration.Bundle
	filename := c.String("bundle")
	if (filename != "") == (c.String("run") != "") {
		return bundle, configError("specify exactly one of --run or --bundle")
	}
	if filename == "" {
		id, dir := c.String("run"), c.String("data-dir")
		if !aiRunID.MatchString(id) {
			return bundle, configError("invalid AI run ID")
		}
		if dir == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return bundle, err
			}
			dir = filepath.Join(home, ".smt")
		}
		filename = filepath.Join(dir, "runs", id, "ai", "bundle.json")
	}
	stat, err := os.Stat(filename)
	if err != nil {
		return bundle, err
	}
	if !stat.Mode().IsRegular() || stat.Size() > maxBundleBytes {
		return bundle, configError("invalid AI evidence file")
	}
	f, err := os.Open(filename)
	if err != nil {
		return bundle, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxBundleBytes+1))
	if err != nil {
		return bundle, err
	}
	if len(raw) > maxBundleBytes {
		return migration.Bundle{}, configError("AI evidence exceeds the bundle limit")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&bundle); err != nil || dec.Decode(new(any)) != io.EOF || bundle.Version != migration.BundleVersion {
		return migration.Bundle{}, configError("invalid AI evidence or unsupported version")
	}
	return bundle, nil
}

func writeAIReport(w io.Writer, report migration.Report) {
	fmt.Fprintf(w, "AI migration %q (%q to %q): %q\n", report.RunID, report.SourceEngine, report.TargetEngine, report.Outcome)
	fmt.Fprintf(w, "Tables %q. Required operations %q. Untested %q.\n", report.Tables, report.Required, report.Untested)
	fmt.Fprintf(w, "Cases %d matched, %d different, %d unverified, %d excluded, %d proposed.\n",
		report.Counts.Matched, report.Counts.Different, report.Counts.Unverified, report.Counts.Excluded, report.Counts.Proposed)
	for _, gap := range report.CatalogGaps {
		fmt.Fprintf(w, "Catalog gap %q %q: %q\n", gap.Table, gap.Object, gap.Reason)
	}
	if len(report.CoverageGaps) > 0 {
		fmt.Fprintf(w, "Coverage gaps %q.\n", report.CoverageGaps)
	}
	if report.Selected != nil && *report.Selected >= 0 && *report.Selected < len(report.Attempts) {
		for _, c := range report.Attempts[*report.Selected].Cases {
			if c.Verdict != migration.MatchedAcceptance && c.Verdict != migration.MatchedRejection {
				fmt.Fprintf(w, "Case %q step %d: %q %q\n", c.ID, c.Step, c.Verdict, c.Issue)
			}
		}
	}
}

func writeVerifiedOutput(out string, b migration.Bundle) error {
	if out == "" {
		return nil
	}
	if b.Report.Outcome != migration.VerifiedForSuite || b.Report.Selected == nil {
		return configError("output requires verified evidence")
	}
	if stat, err := os.Lstat(out); err == nil && !stat.Mode().IsRegular() {
		return configError("output must be a regular file")
	} else if err != nil && !os.IsNotExist(err) {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(out), ".smt-ai-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, writeErr := io.WriteString(f, b.Report.Attempts[*b.Report.Selected].Script)
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), out)
}
