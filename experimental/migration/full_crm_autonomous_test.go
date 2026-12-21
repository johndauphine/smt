//go:build smt_scratch_integration

package migration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"golang.org/x/sync/errgroup"
)

// No input pins, previous run, manual selection or per-direction filters.
// The only API that can generate a replacement is the configured model.
const (
	crmAuthorLimit      = 3
	crmTranslationLimit = 5
	crmActionCount      = 15 * 4
)

type crmTrial struct {
	Pin           crmPin
	Stage         Stage
	Issue, Detail string
	// The bounded diagnostic sent on this call. The preceding pin identifies
	// the exact previous script, which need not be embedded a second time.
	Feedback    string `json:",omitempty"`
	Matched     int
	EmailChecks int
}
type crmDirection struct {
	Direction   string
	Suite       crmPin
	AuthorCalls []crmPin
	Repairs     []TestFeedback
	Attempts    []crmTrial
	Evidence    map[string]string
	Stop        string
}
type crmMatrix struct {
	Model, FrozenSHA256, InputSHA256 string
	Directions                       []crmDirection
	FirstPass, Passed, Matched       int
	EmailChecks                      int
}

type crmAuto struct {
	lab       crmLab
	model     Model
	name, dir string
	result    crmDirection
	observe   func(context.Context, crmLab, bool, *crmCapture) (crmRunEvidence, error)
}

func (a *crmAuto) ask(ctx context.Context, req ModelRequest, n int) (string, crmPin, error) {
	if err := ctx.Err(); err != nil {
		return "", crmPin{}, err
	}
	resp, err := a.model.Generate(ctx, req)
	if resp.Call.Role == "" {
		resp.Call.Role = req.Role
	}
	path := filepath.Join(a.dir, fmt.Sprintf("%s-%02d.json", req.Role, n))
	digest, saveErr := saveCRM(path, fullResponse{a.lab.cell.Source, a.lab.cell.Target, sha(req.SourceDescription), a.name, req.Role, resp})
	if saveErr != nil {
		return "", crmPin{}, saveErr
	}
	pin := crmPin{path, digest}
	if ctx.Err() != nil {
		return "", pin, ctx.Err()
	}
	if err != nil || resp.Call.Role != req.Role || resp.Call.Failure != "" || resp.Call.Finish != "completed" || resp.Call.Model != a.name || !confirmedOpenAIModel(a.name, resp.Call.ReportedModel) || resp.ColumnLists != (req.Role == TestAuthor) {
		return "", pin, fmt.Errorf("incomplete or unconfirmed %s response", req.Role)
	}
	return resp.Content, pin, nil
}

// Only protocol and pinned schema facts may be used for pre-freeze repairs.
// The author never receives SQL candidates, raw provider errors or row data.
func reviewCRMProposal(content string, spec crmSpec, catalog crmCapture) ([]Case, TestFeedback) {
	cases, err := decodeTestProposal(content, true)
	if err != nil {
		return nil, TestFeedback{Issue: "invalid_test_protocol"}
	}
	if crmValidateActions(spec, cases) != nil || len(catalog.Tables) != len(cases) {
		return nil, TestFeedback{Issue: "require_four_ordered_actions_per_table_with_exact_columns_and_keys"}
	}
	for i, tbl := range catalog.Tables {
		if err := catalog.checkCase(tbl, cases[i]); err != nil {
			return nil, TestFeedback{Issue: err.Error(), Table: tbl.Name, CasePosition: i + 1}
		}
	}
	return cases, TestFeedback{}
}

func (a *crmAuto) freeze(ctx context.Context, catalog crmCapture) error {
	req := crmModelRequest(a.lab.cell, a.lab.plan.source, TestAuthor)
	for n := 1; n <= crmAuthorLimit; n++ {
		content, pin, err := a.ask(ctx, req, n)
		a.result.AuthorCalls = append(a.result.AuthorCalls, pin)
		if err != nil {
			return err
		}
		cases, finding := reviewCRMProposal(content, a.lab.plan.spec, catalog)
		if finding.Issue == "" {
			a.lab.plan.cases = cases
			a.result.Suite = pin
			return nil
		}
		a.result.Repairs = append(a.result.Repairs, finding)
		req.TestFeedback = &finding
	}
	return fmt.Errorf("test_author_budget_exhausted")
}

func (a *crmAuto) record(name string, value any) error {
	h, err := saveCRM(filepath.Join(a.dir, name+".json"), value)
	if err == nil {
		a.result.Evidence[name] = h
	}
	return err
}

func (a *crmAuto) observeOnce(ctx context.Context, target bool, expected *crmCapture, label string) (crmRunEvidence, error) {
	if err := ctx.Err(); err != nil {
		return crmRunEvidence{}, err
	}
	run, err := a.observe(ctx, a.lab, target, expected)
	if saveErr := a.record(label, run); saveErr != nil {
		if err != nil {
			// A missing record makes even a correctable finding terminal.
			return run, fmt.Errorf("%v (saving evidence: %w)", err, saveErr)
		}
		return run, saveErr
	}
	if err != nil {
		return run, err
	}
	if err := ctx.Err(); err != nil {
		return run, err
	}
	return run, run.complete(a.lab.cell.Source)
}

// On a valid catalog, execute twice on fresh leases. Unstable replay or
// unconfirmed cleanup cannot be used to ask the model for another script.
func (a *crmAuto) repeat(ctx context.Context, target bool, expected *crmCapture, label string) (crmRunEvidence, error) {
	run, err := a.observeOnce(ctx, target, expected, label)
	if err != nil {
		return run, err
	}
	again, err := a.observeOnce(ctx, target, &run.Capture, label+"-repeat")
	if err != nil {
		// A finding seen only on repeat is unstable, never retryable.
		var finding *crmFinding
		if errors.As(err, &finding) {
			return run, fmt.Errorf("unstable replay: %v", err)
		}
		return run, fmt.Errorf("failed replay: %w", err)
	}
	if !run.stable(again) {
		return run, fmt.Errorf("unstable replay")
	}
	return run, nil
}

// Syntax messages are produced by the restricted grammar. Catalog differences
// refer only to pinned source names. Never send native error text or snapshots.
func crmCorrection(a Attempt, target string) *Correction {
	detail := a.Build.Detail
	if len(detail) > 512 || detail == "" {
		return nil
	}
	if a.Issue == "email_check_difference" {
		detail += ". Preserve both chk_emp_email and chk_cust_email. Require exactly one @ with nonempty text before it and nonempty parts separated by a dot after it. Exclude space, tab, LF, vertical tab, form feed and CR anywhere."
		switch target {
		case "mssql":
			detail += " Use LIKE for the shape and exclude a second @ and spaces. Use CHARINDEX with NCHAR(9) through NCHAR(13) for controls. Avoid CHAR and literal controls."
		case "mysql":
			detail += " Use REGEXP_LIKE with [^@[:space:]] and [.] to avoid backslash escapes."
		}
	} else if target == "mssql" {
		switch {
		case a.Stage == StagePolicy:
			detail += ". Use only the admitted SQL Server grammar. For JSON use ISJSON, JSON_VALUE and JSON_PATH_EXISTS with simple array indexes 0 through 6. No JSON_QUERY or REPLACE. Only Latin1_General_100_BIN2 is allowed for explicit collation."
		case strings.HasSuffix(detail, ": nullability"):
			detail += ". Match the catalog nullability, including computed expressions. For nullable computed output over required inputs use a null-propagating CASE with a NULL branch. Keep input nullability, result width and persistence."
		case strings.HasSuffix(detail, ": default value or generator"):
			detail += ". Preserve the source default, generator and temporal precision. Keep plain ASCII defaults unprefixed and retain Unicode destination types."
		}
	}
	return &Correction{PreviousScript: a.Script, Issue: a.Issue, Detail: detail, Stage: a.Stage}
}

func (a *crmAuto) assess(ctx context.Context, source crmRunEvidence, script string) (Attempt, error) {
	trial := &a.result.Attempts[len(a.result.Attempts)-1]
	attempt := Attempt{Script: script, ScriptSHA: sha(script), Stage: StagePolicy}
	program, err := parseFullCRM(a.lab.cell.Target, script, a.lab.plan.spec)
	if err != nil {
		attempt.Issue = "script_refused"
		attempt.Build.Detail = err.Error()
		return attempt, nil
	}
	a.lab.plan.script, a.lab.plan.program = script, program
	dst, err := a.repeat(ctx, true, &source.Capture, fmt.Sprintf("target-%02d", len(a.result.Attempts)))
	if err != nil {
		var finding *crmFinding
		if !errors.As(err, &finding) || ctx.Err() != nil {
			return attempt, err
		}
		attempt.Stage, attempt.Issue, attempt.Build.Detail = finding.stage, finding.issue, finding.detail
		return attempt, nil
	}
	attempt.Stage = StageBehavior
	n, diffs := crmCompare(source.Steps, dst.Steps)
	trial.Matched = n
	trial.EmailChecks = len(dst.EmailChecks)
	if n != crmActionCount {
		attempt.Issue = "behavior_difference"
		attempt.Build.Detail = "Stored state or outcome differs"
		if len(diffs) != 0 {
			attempt.Build.Detail += " at " + diffs[0]
		}
	}
	return attempt, nil
}

func (a *crmAuto) qualify(ctx context.Context, catalog crmCapture) error {
	source, err := a.repeat(ctx, false, &catalog, "source")
	if err != nil {
		return fmt.Errorf("source reference: %w", err)
	}
	var report Report
	steps := translationSteps{
		generate: func(feedback *Correction) (string, error) {
			req := crmModelRequest(a.lab.cell, a.lab.plan.source, Translator)
			req.Correction = feedback
			if feedback != nil {
				req.Instructions += " Return a complete replacement resolving the supplied diagnostic while preserving all unaffected definitions."
			}
			script, pin, err := a.ask(ctx, req, report.DDLCalls)
			trial := crmTrial{Pin: pin}
			if feedback != nil {
				trial.Feedback = feedback.Detail
			}
			a.result.Attempts = append(a.result.Attempts, trial)
			return script, err
		},
		evaluate: func(script string) (Attempt, error) { return a.assess(ctx, source, script) },
		decide: func(attempt Attempt) (bool, *Correction) {
			if attempt.Stage == StageBehavior && attempt.Issue == "" {
				return true, nil
			}
			return false, crmCorrection(attempt, a.lab.cell.Target)
		},
	}
	err = steps.run(ctx, crmTranslationLimit, &report)
	for i, attempt := range report.Attempts {
		tr := &a.result.Attempts[i]
		tr.Stage, tr.Issue, tr.Detail = attempt.Stage, attempt.Issue, attempt.Build.Detail
	}
	if err != nil {
		return err
	}
	a.result.Stop = report.Stop
	return nil
}

// Run the two phases with a global barrier. Even a fast direction cannot
// disclose a translation until every test author has stopped.
func runCRMPhase(pairs []*crmAuto, run func(*crmAuto) error) {
	var group errgroup.Group
	group.SetLimit(3)
	for _, pair := range pairs {
		if pair.result.Stop != "" {
			continue
		}
		group.Go(func() error {
			if err := run(pair); err != nil {
				pair.result.Stop = "failed: " + err.Error()
			}
			return nil // A failed direction does not suppress other directions.
		})
	}
	_ = group.Wait()
}

func verifyCRMPin(p crmPin) error {
	info, err := os.Lstat(p.Path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > maxModelEnvelope*2 {
		return fmt.Errorf("unsafe CRM evidence")
	}
	raw, err := os.ReadFile(p.Path)
	if err != nil || sha(string(raw)) != p.Digest {
		return fmt.Errorf("response pin changed")
	}
	return nil
}

func (a *crmAuto) verifyEvidence(frozen crmPin) error {
	r := a.result
	if r.Stop == "suite_matched" {
		if len(r.AuthorCalls) == 0 || len(r.AuthorCalls) > crmAuthorLimit ||
			r.Suite != frozen || r.Suite != r.AuthorCalls[len(r.AuthorCalls)-1] ||
			len(r.Attempts) == 0 || len(r.Attempts) > crmTranslationLimit {
			return fmt.Errorf("missing or inconsistent frozen selection")
		}
		final := fmt.Sprintf("target-%02d", len(r.Attempts))
		for _, key := range []string{"catalog", "source", "source-repeat", final, final + "-repeat"} {
			if r.Evidence[key] == "" {
				return fmt.Errorf("missing %s evidence", key)
			}
		}
	}
	for _, p := range a.result.AuthorCalls {
		if err := verifyCRMPin(p); err != nil {
			return err
		}
	}
	for _, attempt := range a.result.Attempts {
		if err := verifyCRMPin(attempt.Pin); err != nil {
			return err
		}
	}
	for name, digest := range a.result.Evidence {
		if err := verifyCRMPin(crmPin{filepath.Join(a.dir, name+".json"), digest}); err != nil {
			return err
		}
	}
	return nil
}

func crmSummary(model, frozen string, pins map[string]crmPin, pairs []*crmAuto) (crmMatrix, map[string]crmInput) {
	summary := crmMatrix{Model: model, FrozenSHA256: frozen}
	selected := map[string]crmInput{}
	for _, p := range pairs {
		r := p.result
		if err := p.verifyEvidence(pins[r.Direction]); err != nil {
			if r.Stop == "suite_matched" {
				r.Stop = "failed: " + err.Error()
			} else {
				r.Stop += " (evidence: " + err.Error() + ")"
			}
		}
		if r.Stop == "suite_matched" && len(r.Attempts) > 0 {
			trial := r.Attempts[len(r.Attempts)-1]
			if trial.Matched == crmActionCount && trial.EmailChecks == len(crmEmailProbes(p.lab.cell.Source)) && trial.Stage == StageBehavior && trial.Issue == "" {
				selected[r.Direction] = crmInput{r.Suite, trial.Pin}
				summary.Passed++
				summary.Matched += trial.Matched
				summary.EmailChecks += trial.EmailChecks
				if len(r.AuthorCalls) == 1 && len(r.Attempts) == 1 {
					summary.FirstPass++
				}
			}
		}
		summary.Directions = append(summary.Directions, r)
	}
	return summary, selected
}

func TestAutonomousFullCRM(t *testing.T) {
	dir := os.Getenv("SMT_AI_FULL_CRM_AUTONOMOUS")
	if dir == "" {
		t.Skip("requires explicit autonomous full CRM destination")
	}
	for _, opt := range []string{"INPUT", "SHA256", "ROLE", "GENERATE", "RESULTS"} {
		if os.Getenv("SMT_AI_FULL_CRM_"+opt) != "" {
			t.Fatal("autonomous qualification forbids manual pins, roles or results")
		}
	}
	name := os.Getenv("SMT_AI_OPENAI_ACCEPTANCE_MODEL")
	if !filepath.IsAbs(dir) || !modelIdentifier.MatchString(name) ||
		os.Getenv("SMT_AI_SCRATCH_ACCEPTANCE_MANIFEST") == "" || os.Getenv("SMT_AI_OPENAI_ACCEPTANCE_KEY") == "" {
		t.Fatal("need a fresh absolute destination, model, credential and nine-pair manifest")
	}
	entries := scratchAcceptanceEntries(t)
	if len(entries) != 9 {
		t.Fatal("all nine directions are required")
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	var pairs []*crmAuto
	catalogs := make(map[*crmAuto]crmCapture)
	// The manifest may reuse a slot across directions. Serialize lab operations
	// while independent model requests overlap.
	var sessions sync.Mutex
	observe := func(ctx context.Context, l crmLab, target bool, expected *crmCapture) (crmRunEvidence, error) {
		sessions.Lock()
		defer sessions.Unlock()
		return l.scenario(ctx, target, expected)
	}
	for _, c := range QualificationMatrix() {
		id := c.Source + "_to_" + c.Target
		path := filepath.Join(dir, id)
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
		entry := entries[[2]string{c.Source, c.Target}]
		j, err := NewFileLeaseJournal(entry.JournalDir)
		if err != nil {
			t.Fatal(err)
		}
		entry.Options.Journal = j
		fixture, spec := crmSource(t, c.Source)
		lab := crmLab{entry.Options, c, crmPlan{source: fixture, spec: spec}}
		// Attest both endpoints and check the source metadata before any disclosure.
		catalog, err := lab.capture(ctx, false, nil)
		if err != nil {
			t.Fatalf("%s preflight: %v", id, err)
		}
		pair := &crmAuto{lab: lab, name: name, dir: path, observe: observe, result: crmDirection{Direction: id, Evidence: map[string]string{}}}
		if err := pair.record("catalog", catalog); err != nil {
			t.Fatal(err)
		}
		pairs = append(pairs, pair)
		catalogs[pair] = catalog
	}
	client, err := newCRMClient(name, os.Getenv("SMT_AI_OPENAI_ACCEPTANCE_KEY"))
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	t.Logf("Attested all nine pairs. Generating independent CRM suites with %s", name)
	runCRMPhase(pairs, func(p *crmAuto) error {
		p.model = client
		err := p.freeze(ctx, catalogs[p])
		t.Logf("%s author calls=%d frozen=%t", p.result.Direction, len(p.result.AuthorCalls), err == nil)
		return err
	})
	pins := map[string]crmPin{}
	for _, p := range pairs {
		if p.result.Stop == "" {
			if err := verifyCRMPin(p.result.Suite); err != nil {
				p.result.Stop = "failed: " + err.Error()
				continue
			}
			pins[p.result.Direction] = p.result.Suite
		}
	}
	frozen := fullSave(t, filepath.Join(dir, "frozen.json"), pins)
	t.Logf("Frozen %d suites before translation, digest=%s", len(pins), frozen)
	runCRMPhase(pairs, func(p *crmAuto) error {
		err := p.qualify(ctx, catalogs[p])
		t.Logf("%s DDL calls=%d stop=%s", p.result.Direction, len(p.result.Attempts), p.result.Stop)
		return err
	})
	if err := verifyCRMPin(crmPin{filepath.Join(dir, "frozen.json"), frozen}); err != nil {
		t.Fatal(err)
	}
	summary, selected := crmSummary(name, frozen, pins, pairs)
	if len(selected) == 9 {
		summary.InputSHA256 = fullSave(t, filepath.Join(dir, "input.json"), selected)
	}
	h := fullSave(t, filepath.Join(dir, "matrix.json"), summary)
	t.Logf("Autonomous CRM first=%d passed=%d/9 matched=%d/540 email_checks=%d matrix=%s input=%s", summary.FirstPass, summary.Passed, summary.Matched, summary.EmailChecks, h, summary.InputSHA256)
	for _, r := range summary.Directions {
		if _, ok := selected[r.Direction]; !ok {
			t.Errorf("%s: %s (%d attempts)", r.Direction, r.Stop, len(r.Attempts))
		}
	}
	if len(selected) != 9 {
		t.Fatal("incomplete autonomous CRM matrix")
	}
}
