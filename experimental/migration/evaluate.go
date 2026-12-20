package migration

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/johndauphine/smt/internal/logging"
)

// collectReference observes each test twice on the source copy. A hybrid
// run's copy places the admitted source expressions verbatim.
func collectReference(ctx context.Context, factory ScratchFactory, catalog Catalog, names NameMap, tests []FrozenCase, hybrid bool) ([]ReferenceResult, Build, error) {
	req := ScratchRequest{Side: SourceSide, Engine: catalog.Engine, SourceCatalog: catalog, Names: names, hybrid: hybrid}
	results := make([]ReferenceResult, 0, len(tests))
	var expectedBuild Build
	for _, test := range tests {
		r := ReferenceResult{ID: test.Case.ID, Digest: test.Digest}
		first, issue, err := observeCase(ctx, factory, req, test, &expectedBuild)
		r.First = first
		if err != nil {
			return append(results, r), expectedBuild, err
		}
		second, secondIssue, err := observeCase(ctx, factory, req, test, &expectedBuild)
		r.Second = second
		if err != nil {
			return append(results, r), expectedBuild, err
		}
		r.Issue = referenceIssue(test.Case, first, second, issue, secondIssue)
		if connected(test.Case) && issue == "rejection_unconfirmed" && secondIssue == issue &&
			jsonDigest(first) == jsonDigest(second) && len(first) < len(test.Case.Steps) {
			// Normalization kept the steps before the rejected one, so the
			// rejected step comes next. Both runs agree on where it stopped.
			r.repairStep = len(first) + 1
		}
		results = append(results, r)
	}
	return results, expectedBuild, nil
}

func referenceIssue(c Case, first, second []StepObservation, firstIssue, secondIssue string) string {
	switch {
	case firstIssue != "" || secondIssue != "" || len(first) == 0 || len(second) == 0:
		return "source_observation_incomplete"
	case jsonDigest(first) != jsonDigest(second):
		return "source_observations_disagree"
	case first[len(first)-1].Step != len(c.Steps):
		return "source_setup_rejected"
	case connected(c):
		return connectedReferenceIssue(c, first)
	default:
		return ""
	}
}

// evaluateAttempt rehearses one target script against every frozen case.
// program is non-nil only for a deterministic candidate: the script must
// then be the program's own bytes, the whole-script grammar (which refuses
// the renderer's real output) is skipped, and the scratch request carries
// the program so the native factory can render and compare it again.
func evaluateAttempt(ctx context.Context, factory ScratchFactory, names NameMap, catalog Catalog, tests []FrozenCase, reference []ReferenceResult, script string, program *deterministicProgram) (Attempt, error) {
	a := Attempt{Script: script, ScriptSHA: sha(script), Stage: StagePolicy}
	hybrid := program != nil && program.hybrid
	if hybrid {
		// The attempt records every fill and where it landed.
		a.Fills, a.Provenance = maps.Clone(program.fills), slices.Clone(program.provenance)
	}
	if len(script) > maxScriptBytes || strings.TrimSpace(script) == "" {
		a.Issue = "empty_or_oversized_script"
		return a, nil
	}
	if err := ctx.Err(); err != nil {
		return a, err
	}
	if program != nil {
		// Programs skip Validate, so only the native factory, which checks
		// the program itself, may open them.
		if !runsPrograms(factory) {
			return a, &RunError{StagePolicy, "deterministic_program_requires_native_scratch"}
		}
		if program.script() != script {
			a.Issue = "script_refused"
			return a, nil
		}
	} else {
		valid, err := factory.Validate(ctx, ValidationRequest{Catalog: cloneCatalog(catalog), Names: cloneNames(names), Script: script})
		if err != nil {
			return a, dependencyError(ctx, StagePolicy, "validation_unavailable")
		}
		if !valid {
			a.Issue = "script_refused"
			return a, nil
		}
	}
	req := ScratchRequest{Side: TargetSide, Engine: names.Profile.Engine, Script: script, SourceCatalog: catalog, Names: names, program: program, hybrid: hybrid}
	for i, test := range tests {
		entry := CaseResult{ID: test.Case.ID, Digest: test.Digest, Control: test.Control}
		observations, issue, err := observeCase(ctx, factory, req, test, &a.Build)
		entry.Target = observations
		if err != nil {
			return a, err
		}
		if a.Build.Fidelity == BuildRejected {
			a.Stage, a.Issue = StageBuild, "target_build_rejected"
			return a, nil
		}
		if a.Build.Fidelity == FidelityDifference && names.Profile.sharedProjection() {
			// The projection is a prerequisite for all writes, including
			// setup and independent controls. Keep the failed build as evidence.
			break
		}
		if reference[i].Issue != "" {
			issue = reference[i].Issue
		}
		if issue == "" {
			entry.Verdict, entry.Step = compareEvidence(catalog, names.Profile.sharedProjection(), reference[i].First, observations)
			if entry.Verdict == Unverified {
				entry.Issue = "unclassified_observable_effect"
			}
		} else {
			entry.Verdict, entry.Issue = Unverified, issue
		}
		a.Cases = append(a.Cases, entry)
	}
	if a.Build.Fidelity == FidelityDifference {
		// The reason code alone cannot tell a candidate fault from a
		// comparison limit; the detail names the differing objects.
		logging.Debug("target catalog differs: %s", a.Build.Detail)
		a.Stage, a.Issue = StageStructure, "target_catalog_differs"
	} else {
		a.Stage = StageBehavior
	}
	return a, nil
}

// observeCase verifies the setup independently of the final step. A target
// that rejects a source-valid setup step still gives evidence of a lost write
// when the independently executed prefix confirms the rejection.
func observeCase(ctx context.Context, factory ScratchFactory, req ScratchRequest, test FrozenCase, expectedBuild *Build) ([]StepObservation, string, error) {
	whole, issue, err := observeFresh(ctx, factory, req, test, expectedBuild)
	if err != nil || issue != "" || len(test.Case.Steps) == 1 {
		return whole, issue, err
	}
	prefix := test
	prefix.Case = cloneCase(test.Case)
	prefix.Case.Steps = prefix.Case.Steps[:len(prefix.Case.Steps)-1]
	prefix.Digest = jsonDigest(prefix.Case.Steps)
	if test.Actions.Version != 0 {
		length := len(prefix.Case.Steps)
		prefix.Actions = pairActions(test.Actions.Source[:length], test.Actions.Target[:length])
	}
	setup, issue, err := observeFresh(ctx, factory, req, prefix, expectedBuild)
	if err != nil {
		return whole, "", err
	}
	if issue != "" || jsonDigest(setup) != jsonDigest(whole[:min(len(whole), len(prefix.Case.Steps))]) {
		return whole, "prefix_observations_disagree", nil
	}
	return whole, "", nil
}

func observeFresh(ctx context.Context, factory ScratchFactory, req ScratchRequest, test FrozenCase, expectedBuild *Build) (data []StepObservation, issue string, err error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	sessionReq := req
	sessionReq.SourceCatalog = cloneCatalog(req.SourceCatalog)
	sessionReq.Names = cloneNames(req.Names)
	session, build, openErr := openWorkflowScratch(ctx, factory, sessionReq)
	if session != nil {
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if session.Close(cleanup) != nil {
				err = &RunError{StageCleanup, "scratch_cleanup_unconfirmed"}
			}
		}()
	}
	if openErr != nil || session == nil {
		// The run reports only the reason code; the cause goes to the
		// debug log so an operator can tell a lab fault from a refusal.
		logging.Debug("scratch open on the %v side: %v", req.Side, openErr)
		stage := StageBuild
		if req.Side == SourceSide {
			stage = StageReference
		}
		return nil, "", dependencyError(ctx, stage, "scratch_unavailable")
	}
	if req.Side == SourceSide && build.Fidelity != FidelityPass {
		logging.Debug("source catalog differs: %s", build.Detail)
		return nil, "", &RunError{StageReference, "source_copy_not_faithful"}
	}
	if build.Fidelity != FidelityPass && build.Fidelity != FidelityDifference && build.Fidelity != BuildRejected {
		return nil, "", &RunError{StageBuild, "missing_build_evidence"}
	}
	if build.Fidelity != BuildRejected && build.CatalogKey == "" {
		return nil, "", &RunError{StageBuild, "missing_catalog_fingerprint"}
	}
	if *expectedBuild == (Build{}) {
		*expectedBuild = build
	} else if *expectedBuild != build {
		return nil, "", &RunError{StageBuild, "scratch_catalog_changed"}
	}
	if build.Fidelity == BuildRejected {
		return nil, "build_rejected", nil
	}
	if build.Fidelity == FidelityDifference && req.Names.Profile.sharedProjection() {
		// A shared binding is only valid against the checked projection.
		// Stop before both Observe and the independent prefix rehearsal.
		return nil, "target_catalog_differs", nil
	}
	call := test
	call.Case = cloneCase(test.Case)
	call.Actions = cloneActions(test.Actions)
	raw, observeErr := session.Observe(ctx, call)
	if observeErr != nil {
		stage := StageBehavior
		if req.Side == SourceSide {
			stage = StageReference
		}
		return nil, "", dependencyError(ctx, stage, "scratch_observation_failed")
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	data, issue = normalizeObservation(req.SourceCatalog, test.Case, raw)
	return data, issue, nil
}

func normalizeObservation(catalog Catalog, c Case, steps []StepObservation) ([]StepObservation, string) {
	if len(steps) == 0 || len(steps) > len(c.Steps) {
		return nil, "missing_or_extra_steps"
	}
	result := make([]StepObservation, 0, len(steps))
	for i, step := range steps {
		if step.Step != i+1 || step.Affected == nil {
			return result, "missing_step_or_affected_count"
		}
		switch step.Kind {
		case Accepted:
			if *step.Affected < 0 || step.Reason != nil {
				return result, "write_effect_unconfirmed"
			}
		case Rejected:
			if i != len(steps)-1 && !nullProbe(c, i) || *step.Affected < 0 || !verifiedReason(catalog, step.Reason) {
				return result, "rejection_unconfirmed"
			}
		default:
			return result, "unknown_step_outcome"
		}
		tables, ok := normalizeTables(catalog, step.Tables)
		if !ok {
			return result, "table_observation_incomplete"
		}
		if step.Kind == Accepted && c.Steps[i].Op == Insert {
			before := 0
			if i > 0 {
				before = rowCount(result[i-1].Tables, c.Steps[i].Table)
			}
			after := rowCount(tables, c.Steps[i].Table)
			if *step.Affected != 1 || after != before+1 {
				return result, "inserted_row_unconfirmed"
			}
		}
		affected := *step.Affected
		step.Affected = &affected
		if step.Reason != nil {
			reason := *step.Reason
			step.Reason = &reason
		}
		step.Tables = tables
		step.Warnings = slices.Clone(step.Warnings)
		result = append(result, step)
	}
	if len(result) == 0 || len(result) < len(c.Steps) && result[len(result)-1].Kind != Rejected {
		return result, "missing_final_step"
	}
	return result, ""
}

func rowCount(tables []TableSnapshot, name string) int {
	for _, table := range tables {
		if table.Table == name {
			return len(table.Rows)
		}
	}
	return 0
}

func verifiedReason(catalog Catalog, r *Reason) bool {
	if r == nil {
		return false
	}
	table, ok := catalog.table(r.Table)
	if !ok {
		return false
	}
	switch r.Category {
	case RejectIdentity, RejectNull:
		return slices.Contains(table.Columns, r.Object)
	case RejectRange:
		return slices.Contains(table.Columns, r.Object) || slices.Contains(table.Constraints, r.Object)
	case RejectForeignKey, RejectUnique, RejectCheck:
		return slices.Contains(table.Constraints, r.Object)
	default:
		return false
	}
}

func normalizeTables(catalog Catalog, observations []TableSnapshot) ([]TableSnapshot, bool) {
	return normalizeTableValues(catalog, observations, false)
}

func normalizeTableValues(catalog Catalog, observations []TableSnapshot, documents bool) ([]TableSnapshot, bool) {
	if len(observations) != len(catalog.Tables) {
		return nil, false
	}
	tables := make(map[string]TableSnapshot, len(observations))
	for _, observed := range observations {
		table, ok := catalog.table(observed.Table)
		if _, duplicate := tables[observed.Table]; duplicate || !ok || observed.Rows == nil || len(observed.Rows) > 256 {
			return nil, false
		}

		type keyedRow struct {
			key string
			row map[string]Value
		}
		// The domain depends only on the frozen table, not on any row.
		domains := make(map[string]typedShape)
		if len(observed.Rows) > 0 {
			for _, fact := range table.ColumnFacts {
				if shape, ok := checkedDomain(catalog.Engine, table, fact); ok {
					domains[fact.Name] = shape
				}
			}
		}
		rows := make([]keyedRow, 0, len(observed.Rows))
		for _, raw := range observed.Rows {
			if len(raw) != len(table.Columns) {
				return nil, false
			}
			row := maps.Clone(raw)
			for _, col := range table.Columns {
				value := row[col]
				if value.From != "" || value.Column != "" {
					return nil, false
				}
				shape, typed := domains[col]
				switch {
				case !typed && value.Kind == Number && validNumber(value.Text):
					value.Text = canonicalNumber(value.Text)
				case value.Kind == Null && value.Text == "":
				case typed && typedValueFits(shape, value):
					value = canonicalTyped(value)
					if documents && (shape.special == "json" || shape.special == "jsonb") {
						text, ok := canonicalDocument(value.Text)
						if !ok {
							return nil, false
						}
						value.Text = text
					}
				default:
					return nil, false
				}
				row[col] = value
			}
			key, _ := json.Marshal(row) // rows contain only concrete, validated values
			rows = append(rows, keyedRow{key: string(key), row: row})
		}
		slices.SortFunc(rows, func(a, b keyedRow) int { return strings.Compare(a.key, b.key) })
		normalized := TableSnapshot{Table: table.Name, Rows: make([]map[string]Value, 0, len(rows))}
		for _, row := range rows {
			normalized.Rows = append(normalized.Rows, row.row)
		}
		tables[table.Name] = normalized
	}
	result := make([]TableSnapshot, 0, len(tables))
	for _, table := range catalog.Tables {
		result = append(result, tables[table.Name])
	}
	return result, true
}

func canonicalNumber(raw string) string {
	whole, frac, _ := strings.Cut(raw, ".")
	frac = strings.TrimRight(frac, "0")
	if frac == "" {
		if whole == "-0" {
			return "0"
		}
		return whole
	}
	return whole + "." + frac
}

func compareCase(source, target []StepObservation) (Verdict, int) {
	return compareEvidence(Catalog{}, false, source, target)
}

func compareEvidence(c Catalog, shared bool, source, target []StepObservation) (Verdict, int) {
	warningStep := 0
	for i, src := range source {
		if i >= len(target) {
			return Unverified, i + 1
		}
		dst := target[i]
		switch {
		case src.Kind == Accepted && dst.Kind == Rejected:
			return LostValidWrite, i + 1
		case src.Kind == Rejected && dst.Kind == Accepted:
			return InvalidWrite, i + 1
		case src.Kind == Rejected && *src.Reason != *dst.Reason:
			return ReasonMismatch, i + 1
		case *src.Affected != *dst.Affected || !sameEffects(c, shared, src.Tables, dst.Tables):
			return EffectMismatch, i + 1
		}
		if warningStep == 0 && (slices.ContainsFunc(src.Warnings, scratchWarningUnverified) || slices.ContainsFunc(dst.Warnings, scratchWarningUnverified)) {
			warningStep = i + 1
		}
		if src.Kind == Rejected && i == len(source)-1 && warningStep == 0 {
			return MatchedRejection, i + 1
		}
	}
	if warningStep != 0 {
		return Unverified, warningStep
	}
	return MatchedAcceptance, len(source)
}

func sameEffects(c Catalog, shared bool, a, b []TableSnapshot) bool {
	if jsonDigest(a) == jsonDigest(b) {
		return true
	}
	if !shared {
		return false
	}
	left, ok := normalizeTableValues(c, a, true)
	right, valid := normalizeTableValues(c, b, true)
	return ok && valid && jsonDigest(left) == jsonDigest(right)
}

func scratchWarningUnverified(warning ScratchWarning) bool { return warning.Level == "Warning" }

func coverage(catalog Catalog, required []Operation, tests []FrozenCase, source []ReferenceResult) []string {
	covered := make(map[[2]string]bool)
	for i, ref := range source {
		if ref.Issue != "" || tests[i].Control {
			continue
		}
		for j, step := range ref.First {
			if step.Kind == Accepted && step.Affected != nil && *step.Affected > 0 {
				a := tests[i].Case.Steps[j]
				covered[[2]string{a.Table, string(a.Op)}] = true
			}
		}
	}
	var gaps []string
	for _, op := range required {
		for _, table := range catalog.Tables {
			if !covered[[2]string{table.Name, string(op)}] {
				gaps = append(gaps, fmt.Sprintf("%s %s", op, table.Name))
			}
		}
	}
	return gaps
}

// Report positive writes and independently attributed rejections separately.
// Columns observed in read-back can include generated or defaulted values.
func summarizeSourceCoverage(catalog Catalog, tests []FrozenCase, refs []ReferenceResult) []TableCoverage {
	out := make([]TableCoverage, len(catalog.Tables))
	byName := make(map[string]int, len(catalog.Tables))
	for i, table := range catalog.Tables {
		out[i].Table, byName[table.Name] = table.Name, i
	}
	for i, ref := range refs {
		if ref.Issue != "" || tests[i].Control {
			continue
		}
		for j, step := range ref.First {
			if slices.ContainsFunc(step.Warnings, scratchWarningUnverified) {
				continue
			}
			action := tests[i].Case.Steps[j]
			if step.Kind == Rejected {
				reasons := &out[byName[step.Reason.Table]].Rejections
				if !slices.Contains(*reasons, *step.Reason) {
					*reasons = append(*reasons, *step.Reason)
				}
			} else if step.Affected != nil && *step.Affected > 0 {
				table := &out[byName[action.Table]]
				if !slices.Contains(table.SuccessfulOperations, action.Op) {
					table.SuccessfulOperations = append(table.SuccessfulOperations, action.Op)
				}
				for _, col := range sortedKeys(action.Values) {
					if !slices.Contains(table.SuppliedColumns, col) {
						table.SuppliedColumns = append(table.SuppliedColumns, col)
					}
				}
			}
			for _, snapshot := range step.Tables {
				if len(snapshot.Rows) != 0 {
					out[byName[snapshot.Table]].ObservedColumns = slices.Clone(catalog.Tables[byName[snapshot.Table]].Columns)
				}
			}
		}
	}
	for i := range out {
		table := &out[i]
		slices.Sort(table.SuccessfulOperations)
		slices.Sort(table.SuppliedColumns)
		for _, constraint := range catalog.Tables[i].Constraints {
			if !slices.ContainsFunc(table.Rejections, func(r Reason) bool { return r.Object == constraint }) {
				table.ConstraintsWithoutRejection = append(table.ConstraintsWithoutRejection, constraint)
			}
		}
	}
	return out
}
