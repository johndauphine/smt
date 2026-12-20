package orchestrator

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/johndauphine/smt/internal/checkpoint"
	"github.com/johndauphine/smt/internal/ddl"
	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/fidelity"
	"github.com/johndauphine/smt/internal/logging"
	"github.com/johndauphine/smt/internal/schemadiff"
	"github.com/johndauphine/smt/internal/source"
)

// GenerateDDL renders the full create-schema plan without opening or applying
// to a target database. The target block is treated as a dialect descriptor:
// target.type and target.schema influence the SQL, while host/database/user are
// only needed by apply paths. If outputPath is non-empty, it is written before
// the run is marked successful.
func (o *Orchestrator) GenerateDDL(ctx context.Context, outputPath string) (schemadiff.Plan, string, error) {
	runID := o.opts.RunID
	if runID == "" {
		runID = uuid.NewString()
	}

	if err := o.state.CreateRun(runID, checkpoint.RunKindGenerate, o.config.Source.Schema, o.config.Target.Schema, o.config.Sanitized(), o.runProfile, o.runConfig); err != nil {
		return schemadiff.Plan{}, "", fmt.Errorf("recording run start: %w", err)
	}

	// Generate-only runs intentionally skip Slack notifications: nothing was
	// executed against a target, and a "Migration started/completed" ping for
	// every preview misleads operators (#90).
	start := time.Now()

	plan, err := o.renderDDLPlan(ctx, runID)
	if err != nil {
		_ = o.state.CompleteRun(runID, "failed", err.Error())
		return schemadiff.Plan{}, runID, err
	}

	sql := plan.SQL()
	if err := o.writeSQLArtifact(runID, "schema.sql", sql); err != nil {
		_ = o.state.CompleteRun(runID, "failed", err.Error())
		return schemadiff.Plan{}, runID, fmt.Errorf("writing DDL artifact: %w", err)
	}
	if strings.TrimSpace(outputPath) != "" {
		if err := os.WriteFile(outputPath, []byte(sql), 0600); err != nil {
			_ = o.state.CompleteRun(runID, "failed", err.Error())
			return schemadiff.Plan{}, runID, fmt.Errorf("writing output file: %w", err)
		}
	}

	dur := time.Since(start)
	_ = o.state.CompleteRun(runID, "success", "")
	logging.Info("DDL generation complete in %s (%d tables)", dur.Round(time.Millisecond), len(o.tables))
	return plan, runID, nil
}

func (o *Orchestrator) renderDDLPlan(ctx context.Context, runID string) (schemadiff.Plan, error) {
	if err := o.ExtractSchema(ctx, runID); err != nil {
		return schemadiff.Plan{}, err
	}

	renderer, err := o.newCreateDDLRenderer()
	if err != nil {
		return schemadiff.Plan{}, err
	}
	if renderer.fidelityProfile != fidelity.Legacy {
		// Source names must be reserved even when their separate create phase is
		// disabled. Generated type restrictions are intrinsic to this profile.
		for i := range o.tables {
			t := &o.tables[i]
			if err := o.source.LoadIndexes(ctx, t); err != nil {
				return schemadiff.Plan{}, fmt.Errorf("loading fidelity constraint names for %s: %w", t.Name, err)
			}
			if err := o.source.LoadForeignKeys(ctx, t); err != nil {
				return schemadiff.Plan{}, fmt.Errorf("loading fidelity foreign-key names for %s: %w", t.Name, err)
			}
			if err := o.source.LoadCheckConstraints(ctx, t); err != nil {
				return schemadiff.Plan{}, fmt.Errorf("loading fidelity check names for %s: %w", t.Name, err)
			}
		}
	}

	// Fail closed on identifier collisions before emitting any DDL: on a
	// PostgreSQL target, two source names that fold to the same identifier
	// would otherwise fail late (duplicate column) or silently land two
	// source objects on one target object (#189).
	if err := driver.CheckIdentifierCollisions(renderer.targetType, o.tables); err != nil {
		return schemadiff.Plan{}, err
	}

	plan := schemadiff.Plan{}
	if ddl, err := renderer.ddlRenderer.CreateSchemaDDL(); err != nil {
		return schemadiff.Plan{}, err
	} else if ddl != "" {
		plan.Statements = append(plan.Statements, schemadiff.Statement{
			Description: fmt.Sprintf("create target schema %s", renderer.targetSchema),
			SQL:         stripTrailingSemicolons(ddl),
			Risk:        schemadiff.RiskSafe,
			Kind:        schemadiff.StatementKindSchema,
			Object:      renderer.targetSchema,
		})
	}

	tableStatements, err := o.renderCreateTableStatements(ctx, runID, renderer)
	if err != nil {
		return schemadiff.Plan{}, err
	}
	plan.Statements = append(plan.Statements, tableStatements...)

	if o.config.Migration.CreateIndexes {
		stmts, err := o.renderCreateIndexStatements(ctx, runID, renderer)
		if err != nil {
			return schemadiff.Plan{}, err
		}
		plan.Statements = append(plan.Statements, stmts...)
	}
	if o.config.Migration.CreateForeignKeys {
		stmts, err := o.renderCreateForeignKeyStatements(ctx, runID, renderer)
		if err != nil {
			return schemadiff.Plan{}, err
		}
		plan.Statements = append(plan.Statements, stmts...)
	}
	if o.config.Migration.CreateCheckConstraints {
		stmts, err := o.renderCreateCheckStatements(ctx, runID, renderer)
		if err != nil {
			return schemadiff.Plan{}, err
		}
		plan.Statements = append(plan.Statements, stmts...)
	}

	// Record the deterministic inputs (versions + fingerprints) that produced
	// this plan, next to schema.sql. Both the create-preview and apply paths
	// render through here, so the manifest covers both (#64).
	if err := o.writeRunManifest(ctx, runID, renderer, plan.SQL()); err != nil {
		return schemadiff.Plan{}, fmt.Errorf("writing run manifest: %w", err)
	}

	return plan, nil
}

type createDDLRenderer struct {
	sourceType           string
	targetType           string
	targetSchema         string
	sourceContext        *driver.DatabaseContext
	targetContext        *driver.DatabaseContext // nil in generate-only mode (no target connection)
	unknownTypePolicy    string
	fidelityProfile      fidelity.Profile
	ddlRenderer          ddl.Renderer
	aiReviewEnabled      bool
	aiReviewMode         string
	reviewWarnings       *reviewWarningRecorder
	tableVerifier        driver.TableDDLReviewer
	finalizationVerifier driver.FinalizationDDLReviewer
}

func (o *Orchestrator) newCreateDDLRenderer() (createDDLRenderer, error) {
	targetType := canonicalDBType(o.config.Target.Type)
	sourceType := canonicalDBType(o.config.Source.Type)
	ddlRenderer, err := ddl.NewRenderer(targetType, o.config.Target.Schema, o.config.SchemaGeneration.UnknownTypePolicy)
	if err != nil {
		return createDDLRenderer{}, err
	}
	ddlRenderer = ddlRenderer.WithSource(sourceType)
	profile, err := fidelity.ParseProfile(o.config.SchemaGeneration.FidelityProfile)
	if err != nil {
		return createDDLRenderer{}, err
	}
	if profile != fidelity.Legacy && o.opts.ApplySuggested {
		return createDDLRenderer{}, fmt.Errorf("AI-authored suggested SQL is not supported by opt-in fidelity profiles")
	}
	// Validate the capability even when source filters select no tables, before
	// emitting a schema or initializing an optional review provider.
	if _, err := ddlRenderer.AssessTableFidelity(&driver.Table{}, profile); err != nil {
		return createDDLRenderer{}, err
	}

	reviewEnabled := aiReviewEnabled(o.config)

	var verifier driver.TypeMapper
	if reviewEnabled {
		if name := strings.TrimSpace(o.config.AIReview.Model); name != "" {
			vm, err := driver.NewAITypeMapperByName(name)
			if err != nil {
				return createDDLRenderer{}, fmt.Errorf("loading AI review provider %q: %w", name, err)
			}
			verifier = vm
		} else {
			vm, err := driver.GetAITypeMapper()
			if err != nil {
				return createDDLRenderer{}, fmt.Errorf("AI review requires an AI provider; configure one in ~/.secrets/smt-config.yaml: %w", err)
			}
			verifier = vm
		}
	}

	var tableVerifier driver.TableDDLReviewer
	var finalizationVerifier driver.FinalizationDDLReviewer
	if verifier != nil {
		tableVerifier, _ = verifier.(driver.TableDDLReviewer)
		finalizationVerifier, _ = verifier.(driver.FinalizationDDLReviewer)
	}

	var targetContext *driver.DatabaseContext
	if o.target != nil {
		targetContext = o.target.DatabaseContext()
	}

	return createDDLRenderer{
		sourceType:           sourceType,
		targetType:           targetType,
		targetSchema:         o.config.Target.Schema,
		sourceContext:        o.source.DatabaseContext(),
		targetContext:        targetContext,
		unknownTypePolicy:    o.config.SchemaGeneration.UnknownTypePolicy,
		fidelityProfile:      profile,
		ddlRenderer:          ddlRenderer,
		aiReviewEnabled:      reviewEnabled,
		aiReviewMode:         o.config.AIReview.Mode,
		reviewWarnings:       &reviewWarningRecorder{},
		tableVerifier:        tableVerifier,
		finalizationVerifier: finalizationVerifier,
	}, nil
}

func (o *Orchestrator) renderCreateTableStatements(ctx context.Context, runID string, renderer createDDLRenderer) ([]schemadiff.Statement, error) {
	_ = o.state.UpdatePhase(runID, string(TaskCreateTables))
	total := len(o.tables)
	logging.Info("[%s] rendering %d CREATE TABLE statement(s) (concurrency=%d)", TaskCreateTables, total, o.aiConcurrency())

	statements := make([]schemadiff.Statement, total)
	var done atomic.Int64
	if err := runParallel(ctx, o.tables, o.aiConcurrency(), func(ctx context.Context, i int, t source.Table) error {
		ddl, err := renderer.renderTable(ctx, &t)
		if err != nil {
			fixedDDL, applied := o.handleRenderFailure(ctx, runID, "rendering CREATE TABLE DDL", renderer, &t, err)
			if !applied {
				return fmt.Errorf("rendering table %s: %w", t.Name, err)
			}
			ddl = fixedDDL
		}
		ddl = stripTrailingSemicolons(ddl)
		tableName := driver.NormalizeIdentifier(renderer.targetType, t.Name)
		statements[i] = schemadiff.Statement{
			Table:       tableName,
			Description: fmt.Sprintf("create table %s", t.Name),
			SQL:         ddl,
			Risk:        schemadiff.RiskSafe,
			Kind:        schemadiff.StatementKindTable,
			Object:      tableName,
		}
		n := done.Add(1)
		logging.Info("  ✓ [%d/%d] %s.%s", n, total, o.config.Source.Schema, t.Name)
		return nil
	}); err != nil {
		return nil, err
	}
	return statements, nil
}

func (o *Orchestrator) renderCreateIndexStatements(ctx context.Context, runID string, renderer createDDLRenderer) ([]schemadiff.Statement, error) {
	_ = o.state.UpdatePhase(runID, string(TaskCreateIndexes))
	logging.Info("[%s] loading and rendering indexes (concurrency=%d)", TaskCreateIndexes, o.aiConcurrency())
	results := make([][]schemadiff.Statement, len(o.tables))

	if err := runParallel(ctx, o.tables, o.aiConcurrency(), func(ctx context.Context, i int, t source.Table) error {
		t.Indexes = nil
		if err := o.source.LoadIndexes(ctx, &t); err != nil {
			return fmt.Errorf("loading indexes for %s: %w", t.Name, err)
		}
		stmts := make([]schemadiff.Statement, 0, len(t.Indexes))
		for j := range t.Indexes {
			idx := t.Indexes[j]
			ddl, err := renderer.renderIndex(ctx, &t, &idx)
			if err != nil {
				return fmt.Errorf("rendering index %s: %w", idx.Name, err)
			}
			stmts = append(stmts, schemadiff.Statement{
				Table:       driver.NormalizeIdentifier(renderer.targetType, t.Name),
				Description: fmt.Sprintf("create index %s on %s", idx.Name, t.Name),
				SQL:         stripTrailingSemicolons(ddl),
				Risk:        schemadiff.RiskSafe,
				Kind:        schemadiff.StatementKindIndex,
				Object:      driver.NormalizeIdentifier(renderer.targetType, idx.Name),
			})
		}
		results[i] = stmts
		return nil
	}); err != nil {
		return nil, err
	}
	return flattenStatements(results), nil
}

func (o *Orchestrator) renderCreateForeignKeyStatements(ctx context.Context, runID string, renderer createDDLRenderer) ([]schemadiff.Statement, error) {
	_ = o.state.UpdatePhase(runID, string(TaskCreateFKs))
	logging.Info("[%s] loading and rendering foreign keys (concurrency=%d)", TaskCreateFKs, o.aiConcurrency())
	results := make([][]schemadiff.Statement, len(o.tables))
	// loaded keeps each table with the foreign keys loaded for it, so the
	// cascade-path check below sees every key in every profile (the legacy
	// profile loads keys only here, into per-goroutine copies).
	loaded := make([]driver.Table, len(o.tables))

	if err := runParallel(ctx, o.tables, o.aiConcurrency(), func(ctx context.Context, i int, t source.Table) error {
		t.ForeignKeys = nil
		if err := o.source.LoadForeignKeys(ctx, &t); err != nil {
			return fmt.Errorf("loading FKs for %s: %w", t.Name, err)
		}
		loaded[i] = t
		stmts := make([]schemadiff.Statement, 0, len(t.ForeignKeys))
		for j := range t.ForeignKeys {
			fk := t.ForeignKeys[j]
			fkForTarget := fk
			fkForTarget.RefSchema = renderer.targetSchema
			ddl, err := renderer.renderForeignKey(ctx, &t, &fkForTarget)
			if err != nil {
				return fmt.Errorf("rendering FK %s: %w", fk.Name, err)
			}
			stmts = append(stmts, schemadiff.Statement{
				Table:       driver.NormalizeIdentifier(renderer.targetType, t.Name),
				Description: fmt.Sprintf("create foreign key %s on %s", fk.Name, t.Name),
				SQL:         stripTrailingSemicolons(ddl),
				Risk:        schemadiff.RiskSafe,
				Kind:        schemadiff.StatementKindForeignKey,
				Object:      driver.NormalizeIdentifier(renderer.targetType, fk.Name),
			})
		}
		results[i] = stmts
		return nil
	}); err != nil {
		return nil, err
	}
	// SQL Server refuses foreign keys that form a cascading cycle or a second
	// cascade path between two tables. Refuse here, before any statement is
	// returned or executed, with the keys named, rather than fail mid-apply
	// with error 1750.
	if err := driver.CheckSQLServerCascadePaths(renderer.targetType, loaded); err != nil {
		return nil, err
	}
	return flattenStatements(results), nil
}

func (o *Orchestrator) renderCreateCheckStatements(ctx context.Context, runID string, renderer createDDLRenderer) ([]schemadiff.Statement, error) {
	_ = o.state.UpdatePhase(runID, string(TaskCreateChecks))
	logging.Info("[%s] loading and rendering check constraints (concurrency=%d)", TaskCreateChecks, o.aiConcurrency())
	results := make([][]schemadiff.Statement, len(o.tables))

	if err := runParallel(ctx, o.tables, o.aiConcurrency(), func(ctx context.Context, i int, t source.Table) error {
		t.CheckConstraints = nil
		if err := o.source.LoadCheckConstraints(ctx, &t); err != nil {
			return fmt.Errorf("loading checks for %s: %w", t.Name, err)
		}
		stmts := make([]schemadiff.Statement, 0, len(t.CheckConstraints))
		for j := range t.CheckConstraints {
			chk := t.CheckConstraints[j]
			ddl, err := renderer.renderCheck(ctx, &t, &chk)
			if err != nil {
				fixedDDL, applied := o.handleRenderFailure(ctx, runID, "rendering CHECK constraint DDL", renderer, &t, err)
				if !applied {
					return fmt.Errorf("rendering check %s: %w", chk.Name, err)
				}
				ddl = fixedDDL
			}
			stmts = append(stmts, schemadiff.Statement{
				Table:       driver.NormalizeIdentifier(renderer.targetType, t.Name),
				Description: fmt.Sprintf("create check constraint %s on %s", chk.Name, t.Name),
				SQL:         stripTrailingSemicolons(ddl),
				Risk:        schemadiff.RiskSafe,
				Kind:        schemadiff.StatementKindCheck,
				Object:      driver.NormalizeIdentifier(renderer.targetType, chk.Name),
			})
		}
		results[i] = stmts
		return nil
	}); err != nil {
		return nil, err
	}
	return flattenStatements(results), nil
}

func (r createDDLRenderer) renderTable(ctx context.Context, t *driver.Table) (string, error) {
	ddl, assessment, err := r.ddlRenderer.CreateTableWithFidelity(t, r.fidelityProfile)
	if err != nil {
		return "", err
	}
	for _, finding := range assessment.Findings {
		logging.Warn("fidelity %s: %s.%s: %s", finding.Code, finding.Object.Table, finding.Object.Column, finding.Reason)
	}
	if err := r.reviewTable(ctx, t, ddl); err != nil {
		return "", err
	}
	return ddl, nil
}

func (r createDDLRenderer) renderIndex(ctx context.Context, t *driver.Table, idx *driver.Index) (string, error) {
	ddl, err := r.ddlRenderer.CreateIndexDDL(t, idx)
	if err != nil {
		return "", err
	}
	if err := r.reviewFinalization(ctx, driver.DDLTypeIndex, t, idx, nil, nil, ddl); err != nil {
		return "", err
	}
	return ddl, nil
}

func (r createDDLRenderer) renderForeignKey(ctx context.Context, t *driver.Table, fk *driver.ForeignKey) (string, error) {
	ddl, err := r.ddlRenderer.CreateForeignKeyDDL(t, fk)
	if err != nil {
		return "", err
	}
	if err := r.reviewFinalization(ctx, driver.DDLTypeForeignKey, t, nil, fk, nil, ddl); err != nil {
		return "", err
	}
	return ddl, nil
}

func (r createDDLRenderer) renderCheck(ctx context.Context, t *driver.Table, chk *driver.CheckConstraint) (string, error) {
	ddl, err := r.ddlRenderer.CreateCheckConstraintDDL(t, chk)
	if err != nil {
		return "", err
	}
	if err := r.reviewFinalization(ctx, driver.DDLTypeCheckConstraint, t, nil, nil, chk, ddl); err != nil {
		return "", err
	}
	return ddl, nil
}

func (r createDDLRenderer) reviewTable(ctx context.Context, t *driver.Table, ddl string) error {
	if !r.aiReviewEnabled {
		return nil
	}
	if r.tableVerifier == nil {
		return fmt.Errorf("AI review enabled but no table reviewer is configured")
	}
	verdict, err := r.tableVerifier.VerifyTableDDL(ctx, driver.VerifyTableDDLRequest{
		SourceDBType:  r.sourceType,
		TargetDBType:  r.targetType,
		SourceTable:   t,
		TargetSchema:  r.targetSchema,
		SourceContext: r.sourceContext,
		TargetContext: r.targetContext,
		ProposedDDL:   ddl,
	})
	if err != nil {
		return fmt.Errorf("AI review failed for table %s: %w", t.FullName(), err)
	}
	return r.handleReviewVerdict(fmt.Sprintf("table %s", t.FullName()), reviewMethodDeterministicComparator, verdict)
}

func (r createDDLRenderer) reviewFinalization(ctx context.Context, ddlType driver.DDLType, t *driver.Table, idx *driver.Index, fk *driver.ForeignKey, chk *driver.CheckConstraint, ddl string) error {
	if !r.aiReviewEnabled {
		return nil
	}
	if r.finalizationVerifier == nil {
		return fmt.Errorf("AI review enabled but no finalization reviewer is configured")
	}
	verdict, err := r.finalizationVerifier.VerifyFinalizationDDL(ctx, driver.VerifyFinalizationDDLRequest{
		Type:            ddlType,
		SourceDBType:    r.sourceType,
		TargetDBType:    r.targetType,
		Table:           t,
		TargetSchema:    r.targetSchema,
		TargetContext:   r.targetContext,
		Index:           idx,
		ForeignKey:      fk,
		CheckConstraint: chk,
		ProposedDDL:     ddl,
	})
	if err != nil {
		return fmt.Errorf("AI review failed for %s on %s: %w", ddlType, t.FullName(), err)
	}
	return r.handleReviewVerdict(fmt.Sprintf("%s on %s", ddlType, t.FullName()), reviewMethodDeterministicComparator, verdict)
}

func handleReviewVerdict(mode, label string, verdict *driver.VerifyResult) error {
	return handleReviewVerdictRecorded(mode, label, reviewMethodDeterministicComparator, verdict, nil)
}

func (r createDDLRenderer) handleReviewVerdict(label, method string, verdict *driver.VerifyResult) error {
	return handleReviewVerdictRecorded(r.aiReviewMode, label, method, verdict, r.reviewWarnings)
}

func handleReviewVerdictRecorded(mode, label, method string, verdict *driver.VerifyResult, warnings *reviewWarningRecorder) error {
	// A nil verdict with no error is a reviewer-contract violation: review is
	// enabled but produced no audit result. Fail closed (regardless of mode,
	// like a provider failure) rather than letting apply proceed unreviewed.
	if verdict == nil {
		return fmt.Errorf("AI review for %s produced no verdict (reviewer returned nothing); failing closed", label)
	}
	if verdict.OK {
		logging.Debug("AI review OK: %s", label)
		return nil
	}
	msg := strings.Join(verdict.Issues, "\n  ")
	methodLabel := reviewMethodLabel(method)
	if strings.EqualFold(mode, "fail") {
		return fmt.Errorf("AI review (%s) flagged %d issue(s) on %s:\n  %s", methodLabel, len(verdict.Issues), label, msg)
	}
	if warnings != nil {
		warnings.Record(label, method, verdict.Issues)
	}
	logging.Warn("AI review (%s) flagged %d issue(s) on %s:\n  %s", methodLabel, len(verdict.Issues), label, msg)
	return nil
}

func reviewMethodLabel(method string) string {
	switch method {
	case reviewMethodDeterministicComparator:
		return "deterministic comparator"
	default:
		return "unknown review method"
	}
}

func (o *Orchestrator) writeSQLArtifact(runID, name, sql string) error {
	dir := o.ddlArtifactDir(runID)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, name), []byte(sql), 0600)
}

func flattenStatements(grouped [][]schemadiff.Statement) []schemadiff.Statement {
	var total int
	for _, group := range grouped {
		total += len(group)
	}
	out := make([]schemadiff.Statement, 0, total)
	for _, group := range grouped {
		out = append(out, group...)
	}
	return out
}

func stripTrailingSemicolons(sql string) string {
	sql = strings.TrimSpace(sql)
	for strings.HasSuffix(sql, ";") {
		sql = strings.TrimSpace(strings.TrimSuffix(sql, ";"))
	}
	return sql
}

func canonicalDBType(dbType string) string {
	if d, err := driver.Get(dbType); err == nil {
		return d.Name()
	}
	return strings.ToLower(strings.TrimSpace(dbType))
}
