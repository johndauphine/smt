package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"github.com/johndauphine/smt/experimental/migration"
	"github.com/johndauphine/smt/internal/exitcodes"
	"github.com/johndauphine/smt/internal/logging"
	"github.com/urfave/cli/v2"
)

var aiRunID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func aiCommand(replay *migration.ReplayDependencies) *cli.Command {
	return aiCommandRuntime(replay, realAIRuntime())
}

func aiCommandRuntime(replay *migration.ReplayDependencies, edge aiRuntimeIO) *cli.Command {
	flags := func() []cli.Flag {
		return []cli.Flag{
			&cli.StringFlag{Name: "run", Usage: "Saved AI run ID"},
			dataDirFlag(),
			&cli.StringFlag{Name: "bundle", Usage: "Path to a private standalone bundle or evidence directory"},
			&cli.StringFlag{Name: "digest", Usage: "Independently trusted SHA-256 from the original run"},
			&cli.StringFlag{Name: "verify-key", Usage: "Independently trusted Ed25519 public PEM key"},
		}
	}
	return &cli.Command{Name: "ai", Usage: "Read or replay experimental migration evidence", Subcommands: []*cli.Command{
		{Name: "report", Usage: "Inspect saved evidence offline",
			Flags: append(flags(), &cli.BoolFlag{Name: "json", Usage: "Print a machine-readable report and authentication status"}), Action: func(c *cli.Context) error {
				// Verifying hybrid evidence re-renders the program and can log type
				// mapping warnings before the JSON encoder is reached.
				if c.Bool("json") {
					previous := logging.SwapOutput(c.App.ErrWriter)
					defer logging.SetOutput(previous)
				}
				loaded, err := readAIEvidence(c)
				if err != nil {
					return err
				}
				if c.Bool("json") {
					if err := json.NewEncoder(c.App.Writer).Encode(struct {
						Digest        string
						Authenticated bool
						Report        migration.Report
					}{loaded.Digest, loaded.Authenticated, loaded.Bundle.Report}); err != nil {
						return exitcodes.NewExitError(err, exitcodes.IOError)
					}
					return nil
				}
				writeAIReport(c.App.Writer, loaded.Bundle.Report, loaded.Bundle.Hybrid)
				migration.WriteEvidenceFindings(c.App.Writer, loaded.Bundle)
				if !loaded.Authenticated {
					fmt.Fprintln(c.App.Writer, "Recorded outcome only. Replay requires independently authenticated evidence.")
				}
				return nil
			}},
		{Name: "replay", Usage: "Rehearse authenticated evidence on fresh scratch without a model", Flags: append(flags(), labTrustFlag(), evidenceKeyFlag()), Action: func(c *cli.Context) error {
			loaded, err := readAIEvidence(c)
			if err != nil {
				return err
			}
			if !loaded.Authenticated {
				return configError("replay requires an independently trusted digest or signature key")
			}
			if err := migration.CheckReplayEvidence(loaded.Bundle, loaded.Digest); err != nil {
				return aiOperationError(err)
			}
			ctx, cancel := withSignalCancel(c.Context, c.Duration("shutdown-timeout"))
			defer cancel()
			deps := replay
			if deps == nil {
				fresh, err := makeReplayDependencies(ctx, c, loaded.Bundle, edge)
				if err != nil {
					return configError(err.Error())
				}
				deps = &fresh
			}
			result, err := migration.Replay(ctx, uuid.NewString(), loaded.Bundle, loaded.Digest, *deps)
			writeAIReport(c.App.Writer, result.Bundle.Report, result.Bundle.Hybrid)
			migration.WriteEvidenceFindings(c.App.Writer, result.Bundle)
			if result.Digest != "" {
				fmt.Fprintf(c.App.Writer, "Evidence SHA-256 %s\n", result.Digest)
			}
			if err != nil {
				return aiOperationError(err)
			}
			if err := aiHistoryError(deps.Artifacts); err != nil {
				return err
			}
			if result.Bundle.Report.Outcome != migration.VerifiedForSuite {
				return exitcodes.NewExitError(fmt.Errorf("replay did not verify the declared scope"), exitcodes.ValidationError)
			}
			return nil
		}},
	}}
}

func makeReplayDependencies(ctx context.Context, c *cli.Context, b migration.Bundle, edge aiRuntimeIO) (migration.ReplayDependencies, error) {
	var deps migration.ReplayDependencies
	labs, err := readOperatorLabs(c.String("lab-trust"))
	if err != nil {
		return deps, err
	}
	if b.ProtectionDigest == "" || labs.Labs.ProtectionDigest() != b.ProtectionDigest {
		return deps, fmt.Errorf("fresh lab trust must preserve the saved protected inventory")
	}
	if labs.Labs.Source.Resource.Engine != b.Report.SourceEngine || labs.Labs.Target.Resource.Engine != b.Report.TargetEngine ||
		(b.Catalog.Profile.Version != "" && b.Catalog.Profile.Version != labs.Labs.Source.Version) ||
		(b.TargetNames.Profile.Version != "" && b.TargetNames.Profile.Version != labs.Labs.Target.Version) {
		return deps, fmt.Errorf("fresh lab trust does not match the saved engine pair")
	}
	dir, err := aiDataDir(c, "")
	if err != nil {
		return deps, err
	}
	if err := checkAIStatePath(c, "", labs, dir); err != nil {
		return deps, err
	}
	sc, err := labsRuntime(labs, edge)
	if err != nil {
		return deps, err
	}
	if sc.ProtectionDigest() != b.ProtectionDigest {
		return deps, fmt.Errorf("replay protection inventory changed")
	}
	key, err := readEvidenceSigner(c.String("evidence-key"))
	if err != nil {
		return deps, err
	}
	files, err := migration.NewFileArtifacts(dir, key)
	if err != nil {
		return deps, err
	}
	pair, err := sc.Attest(ctx)
	if err != nil {
		return deps, err
	}
	return migration.ReplayDependencies{Scratch: sc, Labs: &pair, Artifacts: &aiHistoryStore{
		files: files, dataDir: dir, stateFile: c.String("state-file"), kind: "ai_replay",
	}}, nil
}

func readAIEvidence(c *cli.Context) (migration.LoadedEvidence, error) {
	trust := migration.EvidenceTrust{Digest: c.String("digest")}
	if path := c.String("verify-key"); path != "" {
		key, err := readVerificationKey(path)
		if err != nil {
			return migration.LoadedEvidence{}, configError(err.Error())
		}
		trust.PublicKey = key
	}
	if filename, id := c.String("bundle"), c.String("run"); (filename != "") == (id != "") {
		return migration.LoadedEvidence{}, configError("specify exactly one of --run or --bundle")
	} else if id != "" {
		if !aiRunID.MatchString(id) {
			return migration.LoadedEvidence{}, configError("invalid AI run ID")
		}
		dir, err := aiDataDir(c, "")
		if err != nil {
			return migration.LoadedEvidence{}, err
		}
		got, err := migration.LoadEvidence(filepath.Join(dir, "runs", id, "ai"), trust)
		if err == nil && got.Bundle.Report.RunID != id {
			err = fmt.Errorf("evidence run ID disagrees with its path")
		}
		return got, evidenceReadError(err)
	} else {
		abs, err := filepath.Abs(filename)
		if err != nil {
			return migration.LoadedEvidence{}, err
		}
		if stat, err := os.Lstat(abs); err == nil && stat.IsDir() {
			got, err := migration.LoadEvidence(abs, trust)
			return got, evidenceReadError(err)
		}
		got, err := migration.LoadStandaloneEvidence(abs, trust)
		return got, evidenceReadError(err)
	}
}

func evidenceReadError(err error) error {
	if err == nil {
		return nil
	}
	var pathError *os.PathError
	if errors.As(err, &pathError) {
		return exitcodes.NewExitError(err, exitcodes.IOError)
	}
	return exitcodes.NewExitError(err, exitcodes.ValidationError)
}

func aiHistoryError(store migration.ArtifactStore) error {
	if history, ok := store.(*aiHistoryStore); ok && history.historyFailed {
		return exitcodes.NewExitError(fmt.Errorf("AI evidence was saved but run history could not be updated"), exitcodes.StateError)
	}
	return nil
}

func readVerificationKey(path string) (ed25519.PublicKey, error) {
	stat, err := os.Lstat(path)
	if err != nil || !stat.Mode().IsRegular() || stat.Size() > 4096 {
		return nil, fmt.Errorf("verification key must be a bounded public Ed25519 PEM file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	current, err := f.Stat()
	if err != nil || !os.SameFile(stat, current) {
		return nil, fmt.Errorf("verification key changed during read")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(raw) > 4096 {
		return nil, fmt.Errorf("could not read verification key")
	}
	block, rest := pem.Decode(raw)
	if block == nil || block.Type != "PUBLIC KEY" || len(bytes.TrimSpace(rest)) != 0 {
		return nil, fmt.Errorf("verification key must use public PEM encoding")
	}
	k, err := x509.ParsePKIXPublicKey(block.Bytes)
	pub, ok := k.(ed25519.PublicKey)
	if err != nil || !ok {
		return nil, fmt.Errorf("verification key must be Ed25519")
	}
	return pub, nil
}

func aiOperationError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return exitcodes.NewExitError(err, exitcodes.Cancelled)
	}
	var e *migration.RunError
	if !errors.As(err, &e) {
		return err
	}
	code := exitcodes.ValidationError
	switch e.Stage {
	case migration.StageArtifact:
		code = exitcodes.IOError
	case migration.StageProvider:
		code = exitcodes.ConnectionError
		if strings.HasSuffix(e.Code, "_policy") || strings.HasSuffix(e.Code, "_credential") {
			code = exitcodes.ConfigError
		}
		if strings.HasSuffix(e.Code, "_refused") || strings.HasSuffix(e.Code, "_truncated") || strings.HasSuffix(e.Code, "_invalid_reply") {
			code = exitcodes.ValidationError
		}
	case migration.StageCleanup:
		code = exitcodes.TransferError
	case migration.StagePreflight:
		if e.Code == "catalog_unavailable" {
			code = exitcodes.ConnectionError
		}
	}
	return exitcodes.NewExitError(err, code)
}

// writeAIReport prints a run's report. hybrid marks a hybrid bundle, whose
// gap totals are printed even when the schema had no gap.
func writeAIReport(w io.Writer, report migration.Report, hybrid bool) {
	fmt.Fprintf(w, "AI migration %q (%q to %q): %q\n", report.RunID, report.SourceEngine, report.TargetEngine, report.Outcome)
	fmt.Fprintf(w, "Tables %q. Required operations %q. Untested %q.\n", report.Tables, report.Required, report.Untested)
	if len(report.Limitations) > 0 {
		scope := "insert"
		if len(report.Required) > 1 {
			scope = "write"
		}
		for _, note := range report.Limitations {
			fmt.Fprintf(w, "Shared %s scope — %s\n", scope, note)
		}
	}
	if report.CandidateAuthor != "" {
		fmt.Fprintf(w, "Candidate written by %q; no translator calls.\n", report.CandidateAuthor)
	}
	fmt.Fprintln(w, "The verdict applies to this run's frozen scope. See the experimental feature matrix for native qualification.")
	fmt.Fprintf(w, "Cases %d matched, %d different, %d unverified, %d excluded, %d proposed.\n",
		report.Counts.Matched, report.Counts.Different, report.Counts.Unverified, report.Counts.Excluded, report.Counts.Proposed)
	fmt.Fprintf(w, "Cases %d eligible, %d verified on the source, %d scored.\n",
		report.Counts.Eligible, report.Counts.VerifiedSource, report.Counts.Scored)
	for _, issue := range report.ProposalIssues {
		fmt.Fprintf(w, "Proposal case %d %q reason %q.\n", issue.Position, issue.ID, issue.Reason)
	}
	if report.Holdout != nil {
		counts := report.Holdout.Counts
		fmt.Fprintf(w, "Held-out cases %d matched, %d different, %d unverified.\n", counts.Matched, counts.Different, counts.Unverified)
		for _, c := range report.Holdout.Cases {
			if c.Verdict != migration.MatchedAcceptance && c.Verdict != migration.MatchedRejection {
				fmt.Fprintf(w, "Held-out case %q step %d: %q %q\n", c.ID, c.Step, c.Verdict, c.Issue)
			}
		}
	}
	for _, gap := range report.CatalogGaps {
		fmt.Fprintf(w, "Catalog gap %q %q: %q\n", gap.Table, gap.Object, gap.Reason)
	}
	if len(report.CoverageGaps) > 0 {
		fmt.Fprintf(w, "Coverage gaps %q.\n", report.CoverageGaps)
	}
	writeHybridGaps(w, report, hybrid)
	for i, attempt := range report.Attempts {
		counts := attempt.Counts
		fmt.Fprintf(w, "Attempt %d stage %q %q with %d matched, %d different, %d unverified.\n",
			i+1, attempt.Stage, attempt.Issue, counts.Matched, counts.Different, counts.Unverified)
	}
	inspect := -1
	if report.Selected != nil && *report.Selected >= 0 && *report.Selected < len(report.Attempts) {
		inspect = *report.Selected
	}
	if inspect < 0 && len(report.Attempts) > 0 {
		inspect = len(report.Attempts) - 1
	}
	if inspect >= 0 {
		matchedSteps, rejections := 0, 0
		for _, c := range report.Attempts[inspect].Cases {
			if !c.Control && (c.Verdict == migration.MatchedAcceptance || c.Verdict == migration.MatchedRejection) {
				matchedSteps += len(c.Target)
				for _, step := range c.Target {
					if step.Kind == migration.Rejected {
						rejections++
					}
				}
			}
			if c.Control {
				fmt.Fprintf(w, "Control %q verdict %q.\n", c.ID, c.Verdict)
			}
			if c.Verdict != migration.MatchedAcceptance && c.Verdict != migration.MatchedRejection {
				fmt.Fprintf(w, "Case %q step %d: %q %q\n", c.ID, c.Step, c.Verdict, c.Issue)
			}
		}
		if matchedSteps > 0 {
			fmt.Fprintf(w, "Matched %d generated actions including %d rejected writes.\n", matchedSteps, rejections)
		}
	}
	if report.Stop != "" {
		fmt.Fprintf(w, "Stopped with %q.\n", report.Stop)
	}
}

func (o *aiOutput) write(b migration.Bundle) error {
	if o == nil {
		return nil
	}
	script, err := migration.VerifiedSQL(b)
	if err != nil {
		return exitcodes.NewExitError(err, exitcodes.ValidationError)
	}
	if err := o.publish(script); err != nil {
		return exitcodes.NewExitError(err, exitcodes.IOError)
	}
	return nil
}

func (o *aiOutput) publish(script string) error {
	name := filepath.Base(o.path)
	temp := ".smt-ai-" + uuid.NewString()
	f, err := o.root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer o.root.Remove(temp)
	_, writeErr := io.WriteString(f, script)
	if err := errors.Join(writeErr, f.Sync(), f.Close()); err != nil {
		return err
	}
	if o.original == nil {
		// Publish the complete file atomically without replacing an entry
		// that arrived after preflight.
		err := o.root.Link(temp, name)
		if os.IsExist(err) {
			return fmt.Errorf("verified output destination appeared after preflight")
		}
		return err
	}
	current, err := aiOutputEntry(o.root, name)
	if err != nil {
		return err
	}
	if current == nil || !os.SameFile(o.original, current) ||
		o.original.Mode() != current.Mode() || o.original.Size() != current.Size() ||
		!o.original.ModTime().Equal(current.ModTime()) {
		return fmt.Errorf("verified output destination changed after preflight")
	}
	return o.root.Rename(temp, name)
}

// writeHybridGaps reports a hybrid run's gaps: each one's status and
// reason from the gap gates, then the totals and the translator calls the
// phase 5 qualification records. A hybrid run with no gap still prints its
// totals, so zero translator calls are on record. Gap IDs and source names
// only; fills and expressions stay in the evidence bundle.
func writeHybridGaps(w io.Writer, report migration.Report, hybrid bool) {
	if !hybrid && len(report.Gaps) == 0 {
		return
	}
	verified := 0
	for _, g := range report.Gaps {
		if g.Status == migration.GapVerified {
			verified++
		}
		fmt.Fprintf(w, "Gap %q %q on %q: %q %q.\n", g.ID, g.Kind, g.Table, g.Status, g.Reason)
	}
	fmt.Fprintf(w, "Gaps %d found, %d verified, %d unverified. Translator calls %d.\n",
		len(report.Gaps), verified, len(report.Gaps)-verified, report.DDLCalls)
}
