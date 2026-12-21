package migration

// This file runs the hybrid workflow (phase 3, milestone 3 of
// docs/hybrid-ai-migration-plan.md). PlanHybrid is Plan with one change:
// SMT renders the program itself and the translator writes only the
// fragments at its gap sites.
//
//   - The translator receives the gap list, never the whole-script
//     instructions, and replies with one JSON object holding exactly one
//     fragment for each requested gap.
//   - Every fragment passes the fragment grammar before composition, and
//     again at the execution boundary when native scratch renders the
//     program a second time.
//   - A correction names the gaps to replace: a refused fragment with its
//     refusal code, a build rejection with the gaps in the failing
//     statement, a behaviour difference with the gaps on the failing
//     step's table. Fragments that are not replaced carry forward.
//   - The attempt budget, repeated-candidate detection and no-regression
//     selection are those of Plan. A schema with no gaps makes no
//     translator call.
//   - The gap gates (gap_gates.go) give every gap its status. A gap that
//     is not verified caps the run at incomplete.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/johndauphine/smt/internal/ddl/fragment"
	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/logging"
)

// hybridInstructions replace the whole-script translator instructions in
// hybrid mode. The target-specific quoting note is appended per request.
const hybridInstructions = `Return raw JSON only: {"fragments":[{"id":"GAP_ID","sql":"EXPRESSION"}]}, with exactly one fragment for each requested gap and no others. SMT writes every statement itself and places each fragment verbatim at its gap. Each sql is one target-dialect expression on a single line: a value for a default, a boolean predicate for a check. A check may refer only to its gap's listed columns, by their physical target names; a default refers to no column. Use only literals, operators, CASE, CAST and built-in scalar functions. No statements, subqueries, comments, separators, variables or user-defined functions. Preserve the source expression's meaning for every row. On correction return fragments for only the gaps named.`

// maxFragmentGaps bounds the gaps in one translator request.
const maxFragmentGaps = 256

// Gap statuses in Report.Gaps.
const (
	gapUnverified = "unverified"
)

// FragmentColumn is a column in a fragment request: its physical target
// name and its type on both sides.
type FragmentColumn struct {
	Name       string `json:"name"`
	SourceType string `json:"source_type"`
	TargetType string `json:"target_type"`
}

// FragmentGap is one gap in a hybrid translator request.
type FragmentGap struct {
	ID   string    `json:"id"`
	Kind gaps.Kind `json:"kind"`
	// Table and Site are the physical target names of the gap's table and
	// of its column (a default) or constraint (a check).
	Table            string `json:"table"`
	Site             string `json:"site"`
	SourceExpression string `json:"source_expression"`
	SourceEngine     string `json:"source_engine"`
	TargetEngine     string `json:"target_engine"`
	// Column is a default's own column, which its fragment may not name.
	Column *FragmentColumn `json:"column,omitempty"`
	// Columns are the columns a check's fragment may use.
	Columns []FragmentColumn `json:"columns,omitempty"`
}

// GapRefusal is the fragment grammar's refusal of one gap's fill. It
// carries the fixed code, never the fill.
type GapRefusal struct {
	Gap  string
	Code fragment.Code
}

// GapReport is one gap of a hybrid run in the report, by source and
// target names, with its verification status.
type GapReport struct {
	ID          string
	Kind        gaps.Kind
	Table, Site string
	TargetTable string
	TargetSite  string
	Status      string
	Reason      string
}

// PlanHybrid runs the workflow in hybrid mode. The catalog must pass
// hybridAdmission; the scratch factory must be native, because only it
// renders and checks the program again before running it. Nothing is
// applied.
func PlanHybrid(ctx context.Context, req Request, deps Dependencies) (Result, error) {
	req.hybrid = true
	return plan(ctx, req, deps, nil)
}

// gapReports lists a program's gaps for the report, each unverified until
// judgeGaps runs its gates.
func gapReports(program deterministicProgram) []GapReport {
	out := make([]GapReport, 0, len(program.gaps))
	for _, g := range program.gaps {
		out = append(out, GapReport{ID: g.ID, Kind: g.Kind, Table: g.Table, Site: g.Site(),
			TargetTable: g.TargetTable, TargetSite: g.TargetSite, Status: gapUnverified, Reason: gapNotJudged})
	}
	return out
}

// fragmentGaps builds the request entries for a program's gaps, with the
// types of the columns each fragment involves.
func fragmentGaps(c Catalog, program deterministicProgram) ([]FragmentGap, error) {
	out := make([]FragmentGap, 0, len(program.gaps))
	for _, g := range program.gaps {
		table, ok := c.table(g.Table)
		if !ok {
			return nil, fmt.Errorf("gap on unknown table %q", g.Table)
		}
		column := func(source, physical string) (FragmentColumn, error) {
			i := slices.IndexFunc(table.ColumnFacts, func(f ColumnFact) bool { return f.Name == source })
			target, ok := program.columnTypes[table.Name][source]
			if i < 0 || !ok {
				return FragmentColumn{}, fmt.Errorf("column %q.%q has no type", table.Name, source)
			}
			return FragmentColumn{Name: physical, SourceType: sourceTypeLabel(table.ColumnFacts[i]), TargetType: target}, nil
		}
		fg := FragmentGap{ID: g.ID, Kind: g.Kind, Table: g.TargetTable, Site: g.TargetSite,
			SourceExpression: strings.TrimSpace(g.SourceExpr), SourceEngine: program.source, TargetEngine: program.target}
		switch g.Kind {
		case gaps.Default:
			col, err := column(g.Column, g.TargetSite)
			if err != nil {
				return nil, err
			}
			fg.Column = &col
		case gaps.Check:
			if len(g.TargetColumns) != len(table.Columns) {
				return nil, fmt.Errorf("check gap on %q has unbound columns", table.Name)
			}
			for i, source := range table.Columns {
				col, err := column(source, g.TargetColumns[i])
				if err != nil {
					return nil, err
				}
				fg.Columns = append(fg.Columns, col)
			}
		default:
			return nil, fmt.Errorf("gap kind %s is outside the hybrid scope", g.Kind)
		}
		out = append(out, fg)
	}
	return out, nil
}

// sourceTypeLabel writes a column's source type with its length or numeric
// precision and scale, as the catalog records them.
func sourceTypeLabel(col ColumnFact) string {
	switch {
	case col.Length != nil && *col.Length != 0:
		return fmt.Sprintf("%s(%d)", col.NativeType, *col.Length)
	case col.Precision != nil && col.Scale != nil && numericType(col.NativeType) && *col.Scale != 0:
		return fmt.Sprintf("%s(%d,%d)", col.NativeType, *col.Precision, *col.Scale)
	}
	return col.NativeType
}

// hybridModelRequest builds the translator request for the given gaps.
func hybridModelRequest(b Bundle, requested []FragmentGap, feedback *Correction) ModelRequest {
	r := ModelRequest{ProtocolVersion: modelProtocolVersion, MaxOutputTokens: b.Report.MaxOutputTokens, Role: Translator,
		TargetEngine: b.Report.TargetEngine, TargetProfile: b.TargetNames.Profile, Gaps: slices.Clone(requested), Correction: feedback}
	r.Instructions = hybridInstructions
	switch r.TargetEngine {
	case "postgres":
		r.Instructions += ` Double-quote a column name only where PostgreSQL requires it.`
	case "mssql":
		r.Instructions += ` Quote a column name with brackets only where SQL Server requires it.`
	case "mysql":
		r.Instructions += " Quote a column name with backticks only where MySQL requires it. NOT takes one parenthesised predicate."
	}
	return r
}

// errFragmentReply marks a translator reply that is not exactly one
// fragment for each requested gap.
var errFragmentReply = errors.New("fragment reply does not match the requested gaps")

// parseFragmentReply decodes a hybrid reply. It must be one JSON object
// with exactly one fragment for each requested gap and nothing else; a
// fragment's text is bounded but otherwise left to the grammar.
func parseFragmentReply(content string, requested []string) (map[string]string, error) {
	var reply struct {
		Fragments []struct {
			ID  string `json:"id"`
			SQL string `json:"sql"`
		} `json:"fragments"`
	}
	dec := json.NewDecoder(strings.NewReader(content))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&reply); err != nil {
		return nil, errFragmentReply
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errFragmentReply
	}
	if len(reply.Fragments) != len(requested) {
		return nil, errFragmentReply
	}
	fills := make(map[string]string, len(requested))
	for _, f := range reply.Fragments {
		if !slices.Contains(requested, f.ID) || fills[f.ID] != "" || f.SQL == "" || len(f.SQL) > fragment.MaxBytes {
			return nil, errFragmentReply
		}
		fills[f.ID] = f.SQL
	}
	return fills, nil
}

// checkFills runs the fragment grammar on every fill and returns each
// refusal, in gap order, so one correction can name them all.
func checkFills(program deterministicProgram, fills map[string]string) []GapRefusal {
	var refusals []GapRefusal
	for _, g := range program.gaps {
		err := fragment.Check(fills[g.ID], fragment.Context{Target: program.target, Kind: g.Kind, Columns: g.TargetColumns})
		var r *fragment.Refusal
		if errors.As(err, &r) {
			refusals = append(refusals, GapRefusal{Gap: g.ID, Code: r.Code})
		} else if err != nil {
			refusals = append(refusals, GapRefusal{Gap: g.ID, Code: fragment.CodeContext})
		}
	}
	return refusals
}

// hybridSteps is the hybrid counterpart of translationSteps. generate
// returns the fragments for the requested gaps, compose renders a
// program from the full set of fills (or the grammar's refusals),
// evaluate rehearses it, and decide selects or corrects.
type hybridSteps struct {
	generate func(requested []string, feedback *Correction) (map[string]string, error)
	compose  func(fills map[string]string) (deterministicProgram, []GapRefusal, error)
	evaluate func(program deterministicProgram) (Attempt, error)
	decide   func(Attempt) (verified bool, feedback *Correction)
}

// run asks for every gap first, then only for the gaps each correction
// names, carrying the other fills forward. Every model call counts
// against the budget, including one whose fragments the grammar refuses.
func (steps hybridSteps) run(ctx context.Context, budget int, gapIDs []string, r *Report) error {
	fills := map[string]string{}
	requested := slices.Clone(gapIDs)
	var feedback *Correction
	seen := make(map[string]bool)
	r.Stop = "budget_exhausted"
	for range budget {
		if err := ctx.Err(); err != nil {
			return err
		}
		r.DDLCalls++
		reply, err := steps.generate(requested, feedback)
		if errors.Is(err, errFragmentReply) {
			r.Attempts = append(r.Attempts, Attempt{Stage: StagePolicy, Issue: "fragment_reply_invalid"})
			r.Stop = "fragment_reply_invalid"
			logging.Info("hybrid run %s: translator reply did not match the %d requested gaps", r.RunID, len(requested))
			return nil
		}
		if err != nil {
			r.Attempts = append(r.Attempts, Attempt{Stage: StageProvider, Issue: "translator_failed"})
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		next := maps.Clone(fills)
		maps.Copy(next, reply)
		program, refusals, err := steps.compose(next)
		if err != nil {
			return err
		}
		if len(refusals) > 0 {
			refused := make([]string, 0, len(refusals))
			for _, refusal := range refusals {
				refused = append(refused, refusal.Gap)
				delete(next, refusal.Gap)
			}
			r.Attempts = append(r.Attempts, Attempt{Stage: StagePolicy, Issue: "fragment_refused",
				Fills: mergeFills(fills, reply), Refusals: refusals})
			feedback = &Correction{Stage: StagePolicy, Issue: "fragment_refused", Gaps: refused,
				PreviousFills: pickFills(reply, refused), Refusals: refusals}
			fills, requested = next, refused
			logging.Info("hybrid run %s: grammar refused %d of %d fragments; asking again for those gaps", r.RunID, len(refusals), len(reply))
			continue
		}
		script := program.script()
		digest := sha(script)
		if seen[digest] {
			r.Attempts = append(r.Attempts, Attempt{Script: script, ScriptSHA: digest, Stage: StagePolicy, Issue: "repeated_script", Fills: next})
			r.Stop = "repeated_script"
			return nil
		}
		seen[digest] = true
		fills = next

		attempt, err := steps.evaluate(program)
		r.Attempts = append(r.Attempts, attempt)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		verified, correction := steps.decide(attempt)
		logging.Info("hybrid run %s: attempt %d stage %s issue %q, %d gaps to correct", r.RunID, len(r.Attempts), attempt.Stage, attempt.Issue, correctionSize(correction))
		if verified {
			r.Stop = "suite_matched"
			return nil
		}
		if correction == nil || len(correction.Gaps) == 0 {
			r.Stop = "no_correctable_evidence"
			return nil
		}
		feedback, requested = correction, slices.Clone(correction.Gaps)
	}
	return nil
}

func correctionSize(c *Correction) int {
	if c == nil {
		return 0
	}
	return len(c.Gaps)
}

// mergeFills returns a new map holding base updated with extra.
func mergeFills(base, extra map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(extra))
	maps.Copy(out, base)
	maps.Copy(out, extra)
	return out
}

// pickFills returns a new map holding only the given gaps' fills; no ids
// yields an empty map, never every fill.
func pickFills(base map[string]string, ids []string) map[string]string {
	out := make(map[string]string, len(ids))
	for _, id := range ids {
		if fill, ok := base[id]; ok {
			out[id] = fill
		}
	}
	return out
}

// correctedGaps names the gaps a correction asks the model to replace.
//
//   - A build rejection names the gaps whose fills sit in the rejected
//     statement; the native factory records its one-based position in
//     Build.Statement.
//   - A behaviour difference names the gaps on the failing step's table.
//   - A structural difference names none: read-back ignores the
//     expression at a gap site, so no fill can cause one.
func correctedGaps(attempt Attempt, base *Correction, tests []FrozenCase, program []ProgramGap) []string {
	var out []string
	switch attempt.Stage {
	case StageBuild:
		for _, span := range attempt.Provenance {
			if span.Statement == attempt.Build.Statement-1 && !slices.Contains(out, span.Gap) {
				out = append(out, span.Gap)
			}
		}
	case StageBehavior:
		i := slices.IndexFunc(tests, func(t FrozenCase) bool { return t.Case.ID == base.CaseID })
		if i < 0 || base.Step < 1 || base.Step > len(tests[i].Case.Steps) {
			return nil
		}
		table := tests[i].Case.Steps[base.Step-1].Table
		for _, g := range program {
			if g.Table == table {
				out = append(out, g.ID)
			}
		}
	}
	slices.Sort(out)
	return out
}

// runHybrid runs the translation stage of a hybrid plan. skeleton is the
// program rendered without fills; its names are already the frozen target
// names.
func runHybrid(ctx context.Context, b *Bundle, deps Dependencies, req Request, skeleton deterministicProgram) error {
	r := &b.Report
	evaluate := func(program deterministicProgram) (Attempt, error) {
		a, err := evaluateAttempt(ctx, deps.Scratch, b.TargetNames, b.Catalog, b.Tests, b.Source, program.script(), &program)
		a.Counts = countCases(b.Tests, b.Source, a.Cases, len(r.Excluded))
		return a, err
	}
	if len(skeleton.gaps) == 0 {
		// Nothing for a model to write: the program is SMT's alone.
		program, err := renderHybridProgram(b.Catalog, b.TargetNames.Profile, map[string]string{})
		if err != nil {
			return &RunError{StagePolicy, "hybrid_render_failed"}
		}
		logging.Info("hybrid run %s: no gaps, rehearsing SMT's program without a translator call", r.RunID)
		return verifyCandidate(ctx, r, program.script(), func(string) (Attempt, error) { return evaluate(program) })
	}

	// A gap the suite failed to exercise, or cannot tell from its absence,
	// may have a right fragment, so a behaviour correction never names it.
	// A build correction still does: correctedGaps finds those through the
	// attempt's provenance, because a fragment that fails to build is wrong
	// whatever the suite covers.
	uncovered := uncoveredGaps(r.Gaps, b.Tests, b.Source)
	correctable := slices.DeleteFunc(slices.Clone(skeleton.gaps), func(g ProgramGap) bool { return slices.Contains(uncovered, g.ID) })
	requests, err := fragmentGaps(b.Catalog, skeleton)
	if err != nil {
		return &RunError{StagePolicy, "hybrid_render_failed"}
	}
	byID := make(map[string]FragmentGap, len(requests))
	ids := make([]string, 0, len(requests))
	for _, g := range requests {
		byID[g.ID] = g
		ids = append(ids, g.ID)
	}
	steps := hybridSteps{
		generate: func(requested []string, feedback *Correction) (map[string]string, error) {
			asked := make([]FragmentGap, 0, len(requested))
			for _, id := range requested {
				asked = append(asked, byID[id])
			}
			response, err := callModel(ctx, r, deps.Translator, hybridModelRequest(*b, asked, feedback))
			if err != nil {
				return nil, providerRunError(ctx, Translator, err)
			}
			return parseFragmentReply(response.Content, requested)
		},
		compose: func(fills map[string]string) (deterministicProgram, []GapRefusal, error) {
			if refusals := checkFills(skeleton, fills); len(refusals) > 0 {
				return deterministicProgram{}, refusals, nil
			}
			program, err := renderHybridProgram(b.Catalog, b.TargetNames.Profile, fills)
			if err != nil {
				// Every fill passed the grammar, so composition failing is
				// SMT's fault, never the model's.
				return deterministicProgram{}, nil, &RunError{StagePolicy, "hybrid_composition_failed"}
			}
			return program, nil, nil
		},
		evaluate: evaluate,
		decide: func(attempt Attempt) (bool, *Correction) {
			if selectAttempt(r, attempt) {
				return true, nil
			}
			base := correction(attempt, b.Source, b.Tests)
			if base == nil {
				return false, nil
			}
			base.PreviousScript = ""
			base.Detail = correctionDetail(deps.Scratch, attempt, b.Catalog, b.TargetNames)
			base.Gaps = correctedGaps(attempt, base, b.Tests, correctable)
			base.PreviousFills = pickFills(attempt.Fills, base.Gaps)
			return false, base
		},
	}
	return steps.run(ctx, req.MaxAttempts, ids, r)
}

// validHybridEvidence checks a saved bundle's hybrid fields. A hybrid
// bundle is current, has no candidate author, and lists exactly the gaps
// its catalog's skeleton holds, each with the status the gap gates give
// on its saved evidence. Any other bundle carries no hybrid field at all.
func validHybridEvidence(b Bundle) bool {
	r := b.Report
	if !b.Hybrid {
		return len(r.Gaps) == 0 && !slices.ContainsFunc(r.Attempts, func(a Attempt) bool {
			return a.Fills != nil || a.Provenance != nil || a.Refusals != nil
		})
	}
	if b.Version != BundleVersion || r.CandidateAuthor != "" {
		return false
	}
	skeleton, err := renderHybridProgram(b.Catalog, b.TargetNames.Profile, nil)
	// Every gap's status must be the one its gates give on the saved
	// evidence.
	return err == nil && slices.Equal(judgeGaps(gapReports(skeleton), b.Tests, b.Source, selectedAttempt(r)), r.Gaps)
}
