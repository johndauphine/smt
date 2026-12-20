// Package ddl renders deterministic schema DDL from SMT's schema metadata.
package ddl

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/johndauphine/smt/internal/ddl/gaps"
	pgddl "github.com/johndauphine/smt/internal/ddl/postgres"
	"github.com/johndauphine/smt/internal/driver"
	exprir "github.com/johndauphine/smt/internal/expr"
	"github.com/johndauphine/smt/internal/logging"
	"github.com/johndauphine/smt/schema/canonical"
)

// RendererVersion identifies the deterministic renderer's output contract.
// Bump it whenever a change can alter the rendered DDL for the same input
// (a new type mapping, default rewrite, identifier rule, etc.) so persisted
// run manifests distinguish artifacts produced by different renderer logic.
// It is the single "renderer + type-mapper version" token #64 fingerprints
// on — type mapping and DDL rendering are one deterministic unit here.
//
// "2": type mapping moved onto the canonical type IR (#62). The mapper is now
// source-dialect-aware, so the rendered DDL changed for some inputs vs "1"
// (e.g. MySQL tinyint(1) -> BIT/boolean, dialect-correct float/real precision,
// MySQL mediumint and time-with-tz no longer rejected on a pg target).
// "3": canonical spatial rendering and mapping warnings (#121/#122).
// "4": TZ-aware timestamp sources (pg timestamptz, mssql datetimeoffset) now
// render to MySQL TIMESTAMP (time-zone-aware) instead of naive DATETIME (#169).
// "5": DEFAULT/CHECK expressions render through the expression IR
// (internal/expr, #175). All three targets share one source→IR→target
// translation with a common fail-closed gate; output normalizes spacing and
// spellings (e.g. UTC now-defaults become UTC_TIMESTAMP() on MySQL, pg's
// = ANY (ARRAY[...]) checks become IN (...), lexical ::casts are stripped).
// "6": MySQL-target string literals from the expression IR escape backslashes
// and control characters, closing DEFAULT/CHECK corruption and injection paths
// (#201).
// "7": PostgreSQL array element types are preserved through the canonical
// mapper, so bigint[] stays bigint[] and varchar(N)[] keeps N (#198).
// "8": Multi-bit MySQL/PostgreSQL bit-string columns no longer collapse to
// boolean and render with their bit width where supported (#199).
// "9": Decimal/numeric rendering preserves MySQL UNSIGNED, clamps invalid
// target precision/scale, and avoids scale-zero defaults for bare numeric
// on fixed-precision targets (#200).
// "10": PostgreSQL ALTER COLUMN ... TYPE renders only the bare type for
// identity columns; GENERATED ... AS IDENTITY is not valid in that clause
// (#202).
// "11": MSSQL/MySQL computed column definitions preserve NOT NULL inside the
// generated-column branch instead of returning before nullability is appended
// (#203).
// "12": MySQL ALTER COLUMN ... SET DEFAULT parenthesizes function-valued
// defaults such as CURRENT_TIMESTAMP, while column definitions keep their
// engine-specific default form (#204).
// "13": MSSQL-to-MySQL computed string concatenation rewrites column-only
// textual + expressions to CONCAT(...) instead of numeric MySQL addition
// (#205).
// "14": Type-IR fidelity fixes preserve fixed binary widths, map UTF-8
// source varchar/char to MSSQL national types, warn on timetz to MSSQL, and
// log unknown-type warn fallbacks (#218).
// "15": Expression parsing folds nested numeric unary minus instead of
// rendering double-minus SQL that can become a line comment (#221).
// "16": pg/mysql varchar/char map to MSSQL NVARCHAR/NCHAR up to 4000 chars
// (unicode + exact length); above 4000 they fall back to length-preserving
// codepage VARCHAR/CHAR rather than NVARCHAR(MAX), so exact max_length is
// never sacrificed for unicode (#224).
// "17": ClickHouse rejects Nullable(Array(...)) / Nullable(Map(...)) and
// nullable PRIMARY KEY / ORDER BY columns instead of emitting invalid DDL.
// "18": standalone schema side-object DDL adds deterministic index and
// constraint rendering, including fail-closed cross-dialect index predicates.
// "19": foreign-key references honor an explicit referenced schema and emit
// explicit NO ACTION clauses when callers request them.
// "20": public schema-evolution rendering adds deterministic drop, ALTER,
// default, and truncate operations, including explicit session-affinity
// batches for destructive MySQL and SQLite paths.
// "21": opt-in SQL Server to PostgreSQL fidelity constraints; legacy SQL is unchanged.
// "22": SQL Server targets write a RESTRICT foreign-key action as NO ACTION,
// which SQL Server accepts and enforces the same way; SQL Server to SQL
// Server runs keep NONCLUSTERED primary keys and CLUSTERED indexes. A
// signed tinyint from a non-SQL Server source (e.g. MySQL) renders as
// SMALLINT on SQL Server.
// "23": preserve SQL Server tinyint values 128 through 255 on MySQL.
// MySQL hybrid scratch programs render constraints inline.
// "24": preserve offsets on foreign clocks for datetimeoffset. Hybrid
// scratch programs also retain native legacy types and identity options.
// "25": same-engine hybrid programs preserve collations for text checks.
// "26": checked cross-engine hybrid insert projections.
const RendererVersion = "26"

// ScratchCheckCollation returns only declarations whose comparison rules
// the hybrid scratch adapter can preserve. Never interpolate catalog SQL.
func ScratchCheckCollation(engine, name string) (string, bool) {
	switch engine {
	case "mssql":
		switch name {
		case "SQL_Latin1_General_CP1_CI_AS", "Latin1_General_CI_AS", "Latin1_General_100_BIN2", "Latin1_General_100_CI_AS", "Latin1_General_100_CS_AS":
			return " COLLATE " + name, true
		}
	case "mysql":
		switch name {
		case "utf8mb4_0900_ai_ci", "utf8mb4_0900_as_cs", "utf8mb4_0900_as_ci", "utf8mb4_0900_bin", "utf8mb4_bin", "utf8mb4_general_ci", "utf8mb4_unicode_ci", "utf8mb4_unicode_520_ci":
			return " CHARACTER SET utf8mb4 COLLATE " + name, true
		}
	case "postgres":
		// Both scratch sides use the attested database default.
		return "", name == "other:default"
	}
	return "", false
}

// ClickHouseNullableCompositeError reports a nullable composite that ClickHouse
// cannot represent as Nullable(T). Rewriting it to Array(Nullable(T)) would
// change the column's semantics, so callers must choose an explicit model.
type ClickHouseNullableCompositeError struct {
	Type   string
	Column string
}

func (e *ClickHouseNullableCompositeError) Error() string {
	return fmt.Sprintf("ClickHouse does not support Nullable(%s(...)) for column %q", e.Type, e.Column)
}

// ClickHouseNullableKeyError reports a nullable column used by ClickHouse's
// PRIMARY KEY / ORDER BY expression.
type ClickHouseNullableKeyError struct {
	Column string
}

func (e *ClickHouseNullableKeyError) Error() string {
	return fmt.Sprintf("ClickHouse PRIMARY KEY / ORDER BY cannot reference nullable column %q", e.Column)
}

type Renderer struct {
	target            string
	schema            string
	unknownTypePolicy string
	source            string // canonical source dialect; empty = unknown (cross-dialect mappings only)
	strict            bool   // see WithStrictExpressions
	// sites selects gap mode (see WithGaps); gapTable names the source table
	// being rendered, so column-level gaps get a stable ID.
	sharedProjection bool
	sites            *gaps.Sites
	gapTable         string
}

func NewRenderer(target, schema, unknownTypePolicy string) (Renderer, error) {
	target = canonicalTarget(target)
	if target == "" {
		target = "postgres"
	}
	switch target {
	case "postgres", "mssql", "mysql", "sqlite", "clickhouse":
	default:
		return Renderer{}, fmt.Errorf("unsupported deterministic DDL target %q", target)
	}
	if unknownTypePolicy == "" {
		unknownTypePolicy = "fail"
	}
	return Renderer{target: target, schema: schema, unknownTypePolicy: unknownTypePolicy}, nil
}

func (r Renderer) Target() string { return r.target }

// WithSource returns a copy of the renderer that knows the source dialect.
// Same-dialect runs use it to pass types through verbatim where the generic
// cross-dialect mapping would lose semantics (e.g. MySQL TIMESTAMP's UTC
// normalization, tinyint(1)'s boolean convention). An unrecognized or empty
// source leaves cross-dialect behavior unchanged.
func (r Renderer) WithSource(source string) Renderer {
	r.source = canonicalTarget(source)
	return r
}

// WithStrictExpressions returns a copy that refuses, instead of passing to
// the legacy string-rewrite pipeline, any DEFAULT or CHECK expression the
// expression IR cannot render. It also refuses computed columns, filtered
// indexes, expression index keys and the AI fix-suggestion override fields,
// which have no IR path. Accepted input renders byte-identically to the
// default renderer, so RendererVersion is unaffected. The experimental
// deterministic verification path uses it so that catalog text never
// reaches DDL without being parsed into a closed expression tree.
// CreateTableWithFidelity accepts only the legacy profile in strict mode.
func (r Renderer) WithStrictExpressions() Renderer {
	r.strict = true
	return r
}

// WithGaps returns a copy in gap mode (phase 2 of the hybrid AI migration
// plan), on the postgres, mssql and mysql targets. Gap mode implies strict
// mode. Where strict mode would refuse a site that only a legacy rewrite
// could translate, gap mode records a gap in sites instead and renders the
// site as its fill, or as a placeholder when sites holds none:
//
//   - a DEFAULT outside the expression IR: DEFAULT (fill)
//   - a CHECK outside the expression IR: CHECK (fill)
//   - every computed column, keeping the source's storage class
//   - every filtered index on postgres and mssql: WHERE (fill)
//   - a plain column whose source type has no mapping, under the fail
//     unknown-type policy: the fill is the column type
//
// The wrappers are fixed SMT bytes, and fills are never rewritten. Sites
// that strict mode refuses for other reasons (override fields, expression
// index keys, MySQL filtered indexes, MySQL ON UPDATE expressions) still
// fail. A render with no gaps is byte-identical to strict mode, so
// RendererVersion is unaffected. Gaps arise only in table, index and check
// renders; standalone column entry points need a table context (see
// WithGapTable).
func (r Renderer) WithGaps(sites *gaps.Sites) Renderer {
	r.strict = true
	r.sites = sites
	return r
}

// WithGapTable returns a copy whose column-level gaps belong to table. Table
// renders set it themselves; callers rendering a lone column definition in
// gap mode set it first.
func (r Renderer) WithGapTable(table string) Renderer {
	r.gapTable = table
	return r
}

// gap resolves an untranslatable site in gap mode: it fills in the gap's
// dialects, records it, and returns the fill or placeholder to place inside
// the site's fixed wrapper.
func (r Renderer) gap(g gaps.Gap) (string, error) {
	if strings.TrimSpace(g.Table) == "" {
		return "", fmt.Errorf("%s gap at %s has no table context; gap mode resolves sites only within a table, index or check render", g.Kind, g.Site())
	}
	g.Source = r.source
	g.Target = r.target
	text, err := r.sites.Resolve(g)
	if err != nil {
		return "", err
	}
	logging.Debug("deterministic %s renderer: %s gap at %s.%s", r.target, g.Kind, g.Table, g.Site())
	return text, nil
}

// gapTarget reports whether this file's renderer resolves gaps itself: gap
// mode on an mssql or mysql target. The postgres target supports gaps too,
// but its renderer (internal/ddl/postgres) resolves them through
// pgOptions. sqlite and clickhouse ignore sites and behave as in strict
// mode.
func (r Renderer) gapTarget() bool {
	return r.sites != nil && (r.target == "mssql" || r.target == "mysql")
}

// scoped opens a gap scope for one render (see gaps.Sites.Begin). The
// returned finish commits the scope if the render succeeded, so a failed
// render records no gaps. Without sites it is a no-op.
func (r Renderer) scoped() (Renderer, func(error) error) {
	if r.sites == nil {
		return r, func(err error) error { return err }
	}
	scope := r.sites.Begin()
	r.sites = scope
	return r, func(err error) error {
		if err != nil {
			return err
		}
		return scope.Commit()
	}
}

// pgOptions carries this renderer's settings to the PostgreSQL renderer's
// strict entry points.
func (r Renderer) pgOptions() pgddl.Options {
	return pgddl.Options{UnknownTypePolicy: r.unknownTypePolicy, SourceDialect: r.source, StrictExpressions: r.strict,
		Sites: r.sites, Table: r.gapTable}
}

// errStrict reports an expression form that strict mode refuses. It wraps
// exprir.ErrUnsupported so callers can classify it.
func errStrict(what string) error {
	return fmt.Errorf("strict expression mode refuses %s: %w", what, exprir.ErrUnsupported)
}

// PrimaryKeyName is the name CreateTableDDL gives a table's inline primary
// key on this target. Callers that need the emitted name use this instead
// of recomputing it.
func (r Renderer) PrimaryKeyName(t *driver.Table) string {
	if r.target == "postgres" {
		return pgddl.PrimaryKeyName(t.Name)
	}
	return r.normalize("pk_" + t.Name)
}

func (r Renderer) CreateSchemaDDL() (string, error) {
	schema := strings.TrimSpace(r.schema)
	if schema == "" {
		return "", nil
	}
	switch r.target {
	case "postgres":
		return fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", r.quote(schema)), nil
	case "mssql":
		escapedName := strings.ReplaceAll(schema, "'", "''")
		escapedDDL := strings.ReplaceAll(fmt.Sprintf("CREATE SCHEMA %s", r.quote(schema)), "'", "''")
		return fmt.Sprintf("IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'%s') EXEC(N'%s')", escapedName, escapedDDL), nil
	case "mysql":
		return fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", r.quote(schema)), nil
	case "clickhouse":
		return fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", r.quote(schema)), nil
	case "sqlite":
		return "", fmt.Errorf("SQLite does not support creating named schemas")
	default:
		return "", fmt.Errorf("unsupported deterministic DDL target %q", r.target)
	}
}

func (r Renderer) CreateTableDDL(t *driver.Table) (string, map[string]string, error) {
	r, finish := r.scoped()
	sql, types, err := r.createTableDDL(t)
	if err = finish(err); err != nil {
		return "", nil, err
	}
	return sql, types, nil
}

func (r Renderer) createTableDDL(t *driver.Table) (string, map[string]string, error) {
	if r.target == "postgres" {
		if r.strict {
			return pgddl.RenderCreateTableWithOptions(t, r.schema, r.pgOptions())
		}
		return pgddl.RenderCreateTableDDLWithSource(t, r.schema, false, r.unknownTypePolicy, r.source)
	}
	if r.target == "clickhouse" {
		if err := r.validateClickHousePrimaryKey(t); err != nil {
			return "", nil, err
		}
	}

	r.gapTable = t.Name
	tableName := r.normalize(t.Name)
	columnTypes := make(map[string]string, len(t.Columns))
	lines := make([]string, 0, len(t.Columns)+1)
	inlineSQLiteIdentity := r.sqliteInlineIdentity(t)
	for i, col := range t.Columns {
		var (
			def string
			typ string
			err error
		)
		if i == inlineSQLiteIdentity {
			// SQLite accepts AUTOINCREMENT only as INTEGER PRIMARY KEY
			// within a column definition. The public API's table method has
			// the PK context required to make that choice safely.
			def = fmt.Sprintf("%s INTEGER PRIMARY KEY AUTOINCREMENT", r.quote(r.normalize(col.Name)))
			typ = "INTEGER"
		} else {
			def, typ, err = r.ColumnDefinition(col, t.Columns)
		}
		if err != nil {
			return "", nil, fmt.Errorf("mapping column %s.%s: %w", t.Name, col.Name, err)
		}
		columnTypes[col.Name] = typ
		columnTypes[r.normalize(col.Name)] = typ
		lines = append(lines, "    "+def)
	}

	if len(t.PrimaryKey) > 0 && inlineSQLiteIdentity < 0 {
		cols := make([]string, len(t.PrimaryKey))
		for i, c := range t.PrimaryKey {
			cols[i] = r.quote(r.normalize(c))
		}
		if r.target == "clickhouse" {
			// In ClickHouse PRIMARY KEY is a sparse index, not a uniqueness
			// constraint. The public schema API exposes that semantic caveat as a
			// warning while this core renderer keeps the valid type/table syntax.
			lines = append(lines, fmt.Sprintf("    PRIMARY KEY (%s)", strings.Join(cols, ", ")))
		} else {
			// A NONCLUSTERED primary key is kept only SQL Server to SQL
			// Server; other sources have no such storage choice to carry.
			storage := ""
			if r.target == "mssql" && r.source == "mssql" && t.PrimaryKeyNonClustered {
				storage = "NONCLUSTERED "
			}
			lines = append(lines, fmt.Sprintf("    CONSTRAINT %s PRIMARY KEY %s(%s)",
				r.quote(r.PrimaryKeyName(t)), storage, strings.Join(cols, ", ")))
		}
	}

	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE %s (\n", r.qualify(tableName))
	b.WriteString(strings.Join(lines, ",\n"))
	b.WriteString("\n)")
	if r.target == "mysql" {
		b.WriteString(mysqlTableSuffix)
	}
	if r.target == "clickhouse" {
		b.WriteString(" ENGINE = MergeTree ORDER BY ")
		if len(t.PrimaryKey) == 0 {
			b.WriteString("tuple()")
		} else {
			cols := make([]string, len(t.PrimaryKey))
			for i, c := range t.PrimaryKey {
				cols[i] = r.quote(r.normalize(c))
			}
			b.WriteString("(")
			b.WriteString(strings.Join(cols, ", "))
			b.WriteString(")")
		}
	}
	return b.String(), columnTypes, nil
}

// sqliteInlineIdentity returns the index of the column that can use SQLite's
// exact identity form, or -1 when a table-level primary key must be retained.
// AUTOINCREMENT is valid only for a sole INTEGER PRIMARY KEY. Rendering the
// identity column as INTEGER intentionally mirrors DMT's established
// SQLite-create behavior for source integer identities.
func (r Renderer) sqliteInlineIdentity(t *driver.Table) int {
	if r.target != "sqlite" || len(t.PrimaryKey) != 1 {
		return -1
	}
	key := r.normalize(t.PrimaryKey[0])
	for i, col := range t.Columns {
		if r.normalize(col.Name) == key && col.IsIdentity {
			return i
		}
	}
	return -1
}

func (r Renderer) ColumnDefinition(col driver.Column, tableColumns ...[]driver.Column) (string, string, error) {
	r, finish := r.scoped()
	def, typ, err := r.columnDefinition(col, tableColumns...)
	if err = finish(err); err != nil {
		return "", "", err
	}
	return def, typ, nil
}

func (r Renderer) columnDefinition(col driver.Column, tableColumns ...[]driver.Column) (string, string, error) {
	if r.target == "postgres" {
		if r.strict {
			// One render yields both, so a type gap's fill or placeholder
			// is the returned type too.
			return pgddl.RenderColumnWithOptions(col, firstColumns(tableColumns), r.pgOptions())
		}
		def, err := pgddl.RenderColumnDefinitionWithSource(col, firstColumns(tableColumns), r.unknownTypePolicy, r.source)
		if err != nil {
			return "", "", err
		}
		typ, err := pgddl.RenderColumnTypeWithSource(col, r.unknownTypePolicy, r.source)
		return def, typ, err
	}

	colName := r.normalize(col.Name)
	contextColumns := firstColumns(tableColumns)
	colType, err := r.ColumnType(col)
	if err != nil && r.gapTarget() && errors.Is(err, canonical.ErrUnknownType) {
		colType, err = r.typeGap(col, err)
	}
	if err != nil {
		return "", "", err
	}

	if col.IsComputed && r.gapTarget() && col.Generation != nil {
		def, err := col.Generation.Definition(r.target, r.quote(colName), colType, col.ComputedPersisted, col.IsNullable, func(n string) string { return r.quote(r.normalize(n)) })
		return def, colType, err
	}
	if col.IsComputed && r.gapTarget() {
		if strings.TrimSpace(col.ComputedExpression) == "" {
			return "", "", fmt.Errorf("computed column %s has no expression", col.Name)
		}
		return r.computedGap(col, colName, colType, contextColumns)
	}
	if col.IsComputed {
		if r.strict {
			return "", "", errStrict("computed column " + col.Name)
		}
		expr, err := r.computedExpression(col.ComputedExpression, col, colType, contextColumns)
		if err != nil {
			return "", "", fmt.Errorf("mapping computed column %s: %w", col.Name, err)
		}
		if strings.TrimSpace(expr) == "" {
			return "", "", fmt.Errorf("computed column %s has no expression", col.Name)
		}
		switch r.target {
		case "mssql":
			suffix := ""
			if col.ComputedPersisted {
				suffix = " PERSISTED"
			}
			if !col.IsNullable {
				suffix += " NOT NULL"
			}
			return fmt.Sprintf("%s AS (%s)%s", r.quote(colName), expr, suffix), colType, nil
		case "mysql":
			storage := "VIRTUAL"
			if col.ComputedPersisted {
				storage = "STORED"
			}
			nullability := ""
			if !col.IsNullable {
				nullability = " NOT NULL"
			}
			return fmt.Sprintf("%s %s GENERATED ALWAYS AS (%s) %s%s", r.quote(colName), colType, expr, storage, nullability), colType, nil
		}
	}

	var b strings.Builder
	b.WriteString(r.quote(colName))
	b.WriteString(" ")
	b.WriteString(colType)
	if r.gapTarget() && col.CheckCollation != "" {
		clause, ok := ScratchCheckCollation(r.target, col.CheckCollation)
		if !ok || r.source != r.target && !r.sharedProjection {
			return "", "", fmt.Errorf("cannot preserve check collation on %q", colName)
		}
		b.WriteString(clause)
	}
	if col.IsIdentity {
		switch r.target {
		case "mssql":
			if id := col.IdentityOptions; id != nil {
				fmt.Fprintf(&b, " IDENTITY(%d,%d)", id.Start, id.Increment)
			} else {
				b.WriteString(" IDENTITY(1,1)")
			}
		case "mysql":
			if id := col.IdentityOptions; id != nil && (id.Start != 1 || id.Increment != 1) {
				return "", "", fmt.Errorf("MySQL requires a unit identity seed and increment")
			}
			b.WriteString(" AUTO_INCREMENT")
		}
	}
	// ClickHouse expresses nullability in the type (`Nullable(T)`), not as a
	// column constraint. Keep that composition in the DDL layer rather than
	// polluting the dialect-neutral canonical type representation.
	if !col.IsNullable && r.target != "clickhouse" {
		b.WriteString(" NOT NULL")
	}
	if driver.ColumnHasDefault(col) && !col.IsIdentity {
		def, err := r.ColumnDefault(col)
		if err != nil && r.gapTarget() && errors.Is(err, exprir.ErrUnsupported) &&
			strings.TrimSpace(col.DefaultExpressionOverride) == "" {
			// Gap mode: the fill is one value expression, always placed
			// inside SMT's own parentheses (MySQL's expression-default form
			// too), with no target post-processing.
			var fill string
			fill, err = r.gap(gaps.Gap{Kind: gaps.Default, Table: r.gapTable, Column: col.Name,
				SourceExpr: col.DefaultExpression, Columns: gaps.Involving(col, col.DefaultExpression, contextColumns),
				Reason: err.Error()})
			def = "(" + fill + ")"
		}
		if err != nil {
			return "", "", err
		}
		if def != "" {
			b.WriteString(" DEFAULT ")
			b.WriteString(def)
		}
	}
	if r.target == "mysql" && strings.TrimSpace(col.OnUpdateExpression) != "" && !col.IsIdentity {
		updateCol := col
		updateCol.DefaultExpression = col.OnUpdateExpression
		def, err := r.ColumnDefault(updateCol)
		if err != nil && r.strict && errors.Is(err, exprir.ErrUnsupported) {
			// Strict and gap mode name the clause; ON UPDATE is never a
			// gap. The default renderer's error text is unchanged.
			err = errStrict("ON UPDATE of " + col.Name + " outside the expression IR")
		}
		if err != nil {
			return "", "", err
		}
		if def != "" {
			b.WriteString(" ON UPDATE ")
			b.WriteString(def)
		}
	}
	return b.String(), colType, nil
}

// typeGap resolves a column whose source type has no mapping on this
// target. Only a plain column can take a type gap: an identity, computed or
// defaulted column's other clauses depend on knowing the type, so those
// keep the unknown-type error.
func (r Renderer) typeGap(col driver.Column, cause error) (string, error) {
	if col.IsIdentity || col.IsComputed || driver.ColumnHasDefault(col) {
		return "", fmt.Errorf("%w; a type gap needs a plain column, and %s is an identity, computed or defaulted column", cause, col.Name)
	}
	return r.gap(gaps.Gap{Kind: gaps.Type, Table: r.gapTable, Column: col.Name,
		SourceExpr: gaps.SourceType(col), Columns: []gaps.ColumnRef{gaps.Ref(col)}, Reason: cause.Error()})
}

// computedGap renders a computed column in gap mode. A computed column has
// no IR path, so it is always a gap. The fill is one value expression; the
// storage class comes from the source column, never from the fill.
func (r Renderer) computedGap(col driver.Column, colName, colType string, table []driver.Column) (string, string, error) {
	fill, err := r.gap(gaps.Gap{Kind: gaps.Computed, Table: r.gapTable, Column: col.Name,
		SourceExpr: col.ComputedExpression, Columns: gaps.Involving(col, col.ComputedExpression, table),
		Reason: "computed columns have no expression-IR translation"})
	if err != nil {
		return "", "", err
	}
	nullability := ""
	if !col.IsNullable {
		nullability = " NOT NULL"
	}
	if r.target == "mssql" {
		persisted := ""
		if col.ComputedPersisted {
			persisted = " PERSISTED"
		}
		return fmt.Sprintf("%s AS (%s)%s%s", r.quote(colName), fill, persisted, nullability), colType, nil
	}
	storage := "VIRTUAL"
	if col.ComputedPersisted {
		storage = "STORED"
	}
	return fmt.Sprintf("%s %s GENERATED ALWAYS AS (%s) %s%s", r.quote(colName), colType, fill, storage, nullability), colType, nil
}

func (r Renderer) ColumnType(col driver.Column) (string, error) {
	if r.target == "postgres" {
		return pgddl.RenderColumnTypeWithSource(col, r.unknownTypePolicy, r.source)
	}

	dt := normalizeTypeName(col.DataType)
	switch r.target {
	case "mssql":
		return r.mssqlColumnType(col, dt)
	case "mysql":
		return r.mysqlColumnType(col, dt)
	case "sqlite":
		return r.sqliteColumnType(col, dt)
	case "clickhouse":
		return r.clickhouseColumnType(col, dt)
	default:
		return "", fmt.Errorf("unsupported deterministic DDL target %q", r.target)
	}
}

// ColumnDefault renders a column DEFAULT through the expression IR (#175):
// one parse, one per-target renderer, identical coverage to the postgres
// path. Forms outside the IR grammar fall back to the legacy string-rewrite
// pipeline, which for cross-dialect runs ends in the shared fail-closed
// function gate — a foreign function that the renderer cannot translate is
// an error, never a silent passthrough.
func (r Renderer) ColumnDefault(col driver.Column) (string, error) {
	if r.target == "postgres" {
		if r.strict {
			return pgddl.RenderColumnDefaultWithOptions(col, r.pgOptions())
		}
		return pgddl.RenderColumnDefaultDDLWithSource(col, r.unknownTypePolicy, r.source)
	}
	// This target ignores the PostgreSQL-only override splice point; strict
	// mode refuses it instead, so every target holds the same contract.
	if r.strict && strings.TrimSpace(col.DefaultExpressionOverride) != "" {
		return "", errStrict("a verbatim default override on " + col.Name)
	}
	raw := strings.TrimSpace(col.DefaultExpression)
	if raw == "" {
		if !driver.ColumnHasDefault(col) {
			return "", nil
		}
		out := sqlStringLiteral(col.DefaultExpression)
		if r.target == "mysql" {
			out = r.mysqlDefaultForm(out, col)
		}
		return out, nil
	}
	out, err := exprir.Render(exprir.ParseDefault(raw, r.source), r.exprOpts("default", col, nil))
	if err != nil {
		if !errors.Is(err, exprir.ErrUnsupported) {
			return "", err
		}
		if r.strict {
			return "", errStrict("default of " + col.Name + " outside the expression IR")
		}
		out, err = r.legacyDefault(raw)
		if err != nil {
			return "", err
		}
	}
	if r.target == "mysql" {
		out = r.mysqlDefaultForm(out, col)
	}
	return out, nil
}

// legacyDefault is the pre-IR fallthrough for defaults outside the IR
// grammar, gated fail-closed for cross-dialect runs.
func (r Renderer) legacyDefault(raw string) (string, error) {
	expr := stripPostgresCasts(unwrapDefaultParens(raw))
	out, err := r.Expression(expr, nil)
	if err != nil {
		return "", err
	}
	if r.crossDialect() {
		if err := exprir.RejectUnknownFunctions(out, r.target); err != nil {
			return "", err
		}
	}
	return out, nil
}

// crossDialect reports whether the renderer knows it is translating between
// dialects. Same-dialect (and unknown-source) runs keep verbatim semantics:
// the source expression is definitionally valid on the target.
func (r Renderer) crossDialect() bool {
	return r.source != "" && r.source != r.target
}

// exprOpts assembles the IR render options for this target, with column
// context resolved through the same lexical helpers the legacy path used.
func (r Renderer) exprOpts(kind string, col driver.Column, tableCols []driver.Column) exprir.Opts {
	o := exprir.Opts{
		Target:           r.target,
		Source:           r.source,
		Kind:             kind,
		Col:              r.exprColInfo(col),
		SharedProjection: r.sharedProjection,
		QuoteIdent:       func(name string) string { return r.quote(r.normalize(name)) },
	}
	if len(tableCols) > 0 {
		o.Columns = make(map[string]exprir.ColInfo, len(tableCols))
		for _, c := range tableCols {
			o.Columns[strings.ToLower(c.Name)] = r.exprColInfo(c)
		}
	}
	return o
}

func (r Renderer) exprColInfo(col driver.Column) exprir.ColInfo {
	dt := strings.ToLower(strings.TrimSpace(col.DataType))
	if dt == "" {
		return exprir.ColInfo{}
	}
	return exprir.ColInfo{
		Boolean:           r.isBooleanColumn(col),
		Textual:           isTextualSourceType(col.DataType),
		TZAware:           dt == "datetimeoffset" || dt == "timestamptz" || dt == "timestamp with time zone",
		JSON:              isJSONSourceType(col.DataType),
		Array:             isArraySourceType(col.DataType),
		DatetimePrecision: col.DatetimePrecision,
	}
}

var (
	plainNumberLiteralRE   = regexp.MustCompile(`^-?[0-9]+(?:\.[0-9]+)?$`)
	bareCurrentTimestampRE = regexp.MustCompile(`^CURRENT_TIMESTAMP(?:\([0-9]*\))?$`)
)

// mysqlDefaultForm wraps a rendered default in parentheses where MySQL 8
// requires the expression-default form: any non-literal expression, and every
// default on a BLOB/TEXT/JSON column (which accept only expression defaults).
func (r Renderer) mysqlDefaultForm(def string, col driver.Column) string {
	d := strings.TrimSpace(def)
	if d == "" || strings.HasPrefix(d, "(") {
		return d
	}
	upper := strings.ToUpper(d)
	// NULL and bare CURRENT_TIMESTAMP[(n)] are valid unparenthesized (and ON
	// UPDATE accepts only the bare form); larger expressions that merely start
	// with CURRENT_TIMESTAMP still need wrapping.
	if upper == "NULL" || bareCurrentTimestampRE.MatchString(upper) {
		return d
	}
	if isPlainLiteral(d) {
		if r.mysqlRequiresExpressionDefault(col) {
			return "(" + d + ")"
		}
		return d
	}
	return "(" + d + ")"
}

func mysqlSetDefaultForm(def string) string {
	d := strings.TrimSpace(def)
	if d == "" || strings.HasPrefix(d, "(") {
		return d
	}
	upper := strings.ToUpper(d)
	if upper == "NULL" || isPlainLiteral(d) {
		return d
	}
	return "(" + d + ")"
}

func isPlainLiteral(d string) bool {
	if len(d) >= 2 && d[0] == '\'' && d[len(d)-1] == '\'' {
		_, ok := unquoteSQLString(d)
		return ok
	}
	return plainNumberLiteralRE.MatchString(d)
}

func (r Renderer) mysqlRequiresExpressionDefault(col driver.Column) bool {
	typ, err := r.ColumnType(col)
	if err != nil {
		return false
	}
	base := strings.ToUpper(normalizeTypeName(typ))
	return base == "JSON" || base == "GEOMETRY" ||
		strings.HasSuffix(base, "TEXT") || strings.HasSuffix(base, "BLOB")
}

func (r Renderer) CreateIndexDDL(t *driver.Table, idx *driver.Index) (string, error) {
	r, finish := r.scoped()
	sql, err := r.createIndexDDL(t, idx)
	if err = finish(err); err != nil {
		return "", err
	}
	return sql, nil
}

func (r Renderer) createIndexDDL(t *driver.Table, idx *driver.Index) (string, error) {
	if r.target == "postgres" {
		if r.strict {
			return pgddl.RenderCreateIndexWithOptions(t, idx, r.schema, r.pgOptions())
		}
		return pgddl.RenderCreateIndexDDLWithSource(t, idx, r.schema, r.source)
	}
	// In gap mode an mssql index filter is a gap. MySQL has no filtered
	// indexes, so there strict mode's refusal stands.
	filterGap := r.gapTarget() && r.target == "mssql" && strings.TrimSpace(idx.Filter) != ""
	if r.strict && (slices.Contains(idx.ColumnExpressions, true) || strings.TrimSpace(idx.Filter) != "" && !filterGap) {
		return "", errStrict("filtered or expression index " + idx.Name)
	}
	if len(idx.Columns) == 0 {
		return "", fmt.Errorf("index %s has no columns", idx.Name)
	}
	cols := make([]string, len(idx.Columns))
	for i, c := range idx.Columns {
		col, err := r.indexKeyPartDDL(idx, i, c)
		if err != nil {
			return "", err
		}
		cols[i] = col
	}
	var b strings.Builder
	b.WriteString("CREATE ")
	if idx.IsUnique {
		b.WriteString("UNIQUE ")
	}
	// The clustered index is the table's physical order on SQL Server; keep
	// it SQL Server to SQL Server, where the source made that choice.
	if r.target == "mssql" && r.source == "mssql" && idx.IsClustered {
		b.WriteString("CLUSTERED ")
	}
	fmt.Fprintf(&b, "INDEX %s ON %s (%s)", r.quote(r.normalize(idx.Name)), r.qualify(r.normalize(t.Name)), strings.Join(cols, ", "))
	if len(idx.IncludeCols) > 0 && r.target == "mssql" {
		includeCols := make([]string, len(idx.IncludeCols))
		for i, c := range idx.IncludeCols {
			includeCols[i] = r.quote(r.normalize(c))
		}
		fmt.Fprintf(&b, " INCLUDE (%s)", strings.Join(includeCols, ", "))
	}
	if filterGap {
		// The fill is one boolean expression inside SMT's parentheses.
		fill, err := r.gap(gaps.Gap{Kind: gaps.IndexFilter, Table: t.Name, Object: idx.Name,
			SourceExpr: idx.Filter, Columns: gaps.Mentioned(idx.Filter, t.Columns),
			Reason: "index filters have no expression-IR translation"})
		if err != nil {
			return "", err
		}
		b.WriteString(" WHERE (" + fill + ")")
	} else if filter := strings.TrimSpace(idx.Filter); filter != "" {
		if r.target == "mysql" {
			return "", fmt.Errorf("filtered indexes are not supported on mysql target: %s", idx.Name)
		}
		expr, err := r.Expression(filter, t.Columns)
		if err == nil && r.crossDialect() {
			err = exprir.RejectUnknownFunctions(expr, r.target)
		}
		if err != nil {
			return "", fmt.Errorf("mapping filter for index %s: %w", idx.Name, err)
		}
		b.WriteString(" WHERE ")
		b.WriteString(expr)
	}
	return b.String(), nil
}

// CreatePrimaryKeyDDL renders a standalone, named primary-key constraint.
// CreateTableDDL continues to render a table's initial primary key inline;
// this method exists for callers that schedule a primary key separately.
func (r Renderer) CreatePrimaryKeyDDL(t *driver.Table, name string, columns []string) (string, error) {
	return r.createNamedKeyConstraint(t, name, columns, "PRIMARY KEY")
}

// CreateUniqueConstraintDDL renders a standalone, named UNIQUE constraint.
// It is deliberately distinct from CreateIndexDDL with IsUnique: a database
// constraint is part of a table's relational contract, while a unique index
// is an independently managed index artifact.
func (r Renderer) CreateUniqueConstraintDDL(t *driver.Table, name string, columns []string) (string, error) {
	return r.createNamedKeyConstraint(t, name, columns, "UNIQUE")
}

func (r Renderer) createNamedKeyConstraint(t *driver.Table, name string, columns []string, kind string) (string, error) {
	if r.target == "sqlite" || r.target == "clickhouse" {
		return "", fmt.Errorf("standalone %s constraints are not supported on %s target", strings.ToLower(kind), r.target)
	}
	if strings.TrimSpace(t.Name) == "" {
		return "", fmt.Errorf("%s constraint has no table name", strings.ToLower(kind))
	}
	if strings.TrimSpace(name) == "" {
		return "", fmt.Errorf("%s constraint has no name", strings.ToLower(kind))
	}
	if len(columns) == 0 {
		return "", fmt.Errorf("%s constraint %s has no columns", strings.ToLower(kind), name)
	}
	cols := make([]string, len(columns))
	for i, column := range columns {
		if strings.TrimSpace(column) == "" {
			return "", fmt.Errorf("%s constraint %s has an empty column name", strings.ToLower(kind), name)
		}
		cols[i] = r.quote(r.normalize(column))
	}
	return fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s %s (%s)",
		r.qualify(r.normalize(t.Name)),
		r.quote(r.normalize(name)),
		kind,
		strings.Join(cols, ", ")), nil
}

func (r Renderer) indexKeyPartDDL(idx *driver.Index, i int, column string) (string, error) {
	isExpression := i < len(idx.ColumnExpressions) && idx.ColumnExpressions[i]
	if isExpression {
		if r.target != "mysql" {
			return "", fmt.Errorf("expression indexes are not supported on %s target: %s", r.target, idx.Name)
		}
		expr := strings.TrimSpace(column)
		if r.target == "mysql" && !(strings.HasPrefix(expr, "(") && strings.HasSuffix(expr, ")")) {
			expr = "(" + expr + ")"
		}
		return expr, nil
	}
	part := r.quote(r.normalize(column))
	if r.target == "mysql" && i < len(idx.ColumnPrefixLengths) && idx.ColumnPrefixLengths[i] > 0 {
		part += fmt.Sprintf("(%d)", idx.ColumnPrefixLengths[i])
	}
	return part, nil
}

func (r Renderer) CreateForeignKeyDDL(t *driver.Table, fk *driver.ForeignKey) (string, error) {
	if r.target == "postgres" {
		return pgddl.RenderCreateForeignKeyDDL(t, fk, r.schema)
	}
	if len(fk.Columns) == 0 {
		return "", fmt.Errorf("foreign key %s has no columns", fk.Name)
	}
	if len(fk.Columns) != len(fk.RefColumns) {
		return "", fmt.Errorf("foreign key %s has %d columns but %d referenced columns", fk.Name, len(fk.Columns), len(fk.RefColumns))
	}
	cols := make([]string, len(fk.Columns))
	for i, c := range fk.Columns {
		cols[i] = r.quote(r.normalize(c))
	}
	refCols := make([]string, len(fk.RefColumns))
	for i, c := range fk.RefColumns {
		refCols[i] = r.quote(r.normalize(c))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "ALTER TABLE %s ADD CONSTRAINT %s FOREIGN KEY (%s) REFERENCES %s (%s)",
		r.qualify(r.normalize(t.Name)),
		r.quote(r.normalize(fk.Name)),
		strings.Join(cols, ", "),
		r.qualifyForeignKeyReference(fk.RefSchema, fk.RefTable),
		strings.Join(refCols, ", "))
	if action := r.referentialAction(fk.OnDelete); action != "" {
		b.WriteString(" ON DELETE ")
		b.WriteString(action)
	}
	if action := r.referentialAction(fk.OnUpdate); action != "" {
		b.WriteString(" ON UPDATE ")
		b.WriteString(action)
	}
	return b.String(), nil
}

func (r Renderer) CreateCheckConstraintDDL(t *driver.Table, chk *driver.CheckConstraint) (string, error) {
	r, finish := r.scoped()
	sql, err := r.createCheckConstraintDDL(t, chk)
	if err = finish(err); err != nil {
		return "", err
	}
	return sql, nil
}

func (r Renderer) createCheckConstraintDDL(t *driver.Table, chk *driver.CheckConstraint) (string, error) {
	if r.target == "postgres" {
		if r.strict {
			return pgddl.RenderCreateCheckConstraintWithOptions(t, chk, r.schema, r.pgOptions())
		}
		return pgddl.RenderCreateCheckConstraintDDLWithSource(t, chk, r.schema, r.source)
	}
	if r.strict && strings.TrimSpace(chk.DefinitionOverride) != "" {
		return "", errStrict("a verbatim check override on " + chk.Name)
	}
	def := strings.TrimSpace(chk.Definition)
	if def == "" {
		return "", fmt.Errorf("check constraint %s has no definition", chk.Name)
	}
	// Expression IR first (#175); forms outside its grammar fall back to the
	// legacy string-rewrite pipeline with the shared cross-dialect gate.
	expr, err := exprir.Render(exprir.ParseCheck(def, r.source), r.exprOpts("check", driver.Column{}, t.Columns))
	if err != nil && errors.Is(err, exprir.ErrUnsupported) && r.gapTarget() {
		// Gap mode: the fill is one boolean expression inside SMT's own
		// parentheses, with no outer-parenthesis normalisation.
		fill, gapErr := r.gap(gaps.Gap{Kind: gaps.Check, Table: t.Name, Object: chk.Name,
			SourceExpr: chk.Definition, Columns: gaps.Mentioned(def, t.Columns), Reason: err.Error()})
		if gapErr != nil {
			return "", gapErr
		}
		return fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s)",
			r.qualify(r.normalize(t.Name)), r.quote(r.normalize(chk.Name)), fill), nil
	}
	if err != nil && errors.Is(err, exprir.ErrUnsupported) && r.strict {
		err = errStrict("check " + chk.Name + " outside the expression IR")
	} else if err != nil && errors.Is(err, exprir.ErrUnsupported) {
		expr, err = r.Expression(def, t.Columns)
		if err == nil && r.crossDialect() {
			err = exprir.RejectUnknownFunctions(expr, r.target)
		}
	}
	if err != nil {
		return "", fmt.Errorf("mapping check constraint %s: %w", chk.Name, err)
	}
	return fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s)",
		r.qualify(r.normalize(t.Name)),
		r.quote(r.normalize(chk.Name)),
		stripOuterCheckParens(expr)), nil
}

func (r Renderer) DropIndexDDL(tableName, indexName string) string {
	switch r.target {
	case "postgres":
		return fmt.Sprintf("DROP INDEX %s", r.qualify(r.normalize(indexName)))
	case "mssql":
		return fmt.Sprintf("DROP INDEX %s ON %s", r.quote(r.normalize(indexName)), r.qualify(r.normalize(tableName)))
	case "mysql":
		return fmt.Sprintf("DROP INDEX %s ON %s", r.quote(r.normalize(indexName)), r.qualify(r.normalize(tableName)))
	case "sqlite":
		return fmt.Sprintf("DROP INDEX IF EXISTS %s", r.quote(r.normalize(indexName)))
	default:
		return ""
	}
}

func (r Renderer) DropForeignKeyDDL(tableName, fkName string) string {
	switch r.target {
	case "mysql":
		return fmt.Sprintf("ALTER TABLE %s DROP FOREIGN KEY %s", r.qualify(r.normalize(tableName)), r.quote(r.normalize(fkName)))
	default:
		return fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT %s", r.qualify(r.normalize(tableName)), r.quote(r.normalize(fkName)))
	}
}

func (r Renderer) DropCheckDDL(tableName, chkName string) string {
	return fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT %s", r.qualify(r.normalize(tableName)), r.quote(r.normalize(chkName)))
}

func (r Renderer) DropTableDDL(tableName string) string {
	sql, _ := r.DropTableWithOptionsDDL(tableName, false)
	return sql
}

// DropSchemaDDL renders a dialect-safe, idempotent schema/database drop. A
// cascade is intentionally explicit: only PostgreSQL accepts it, and callers
// must opt in before a schema drop may remove dependent objects.
func (r Renderer) DropSchemaDDL(cascade bool) (string, error) {
	schema := strings.TrimSpace(r.schema)
	if schema == "" {
		return "", nil
	}
	if cascade && r.target != "postgres" {
		return "", fmt.Errorf("%s does not support schema-drop CASCADE", r.target)
	}
	switch r.target {
	case "postgres":
		sql := fmt.Sprintf("DROP SCHEMA IF EXISTS %s", r.quote(schema))
		if cascade {
			sql += " CASCADE"
		}
		return sql, nil
	case "mssql":
		escapedName := strings.ReplaceAll(schema, "'", "''")
		escapedDDL := strings.ReplaceAll(fmt.Sprintf("DROP SCHEMA %s", r.quote(schema)), "'", "''")
		return fmt.Sprintf("IF SCHEMA_ID(N'%s') IS NOT NULL EXEC(N'%s')", escapedName, escapedDDL), nil
	case "mysql", "clickhouse":
		return fmt.Sprintf("DROP DATABASE IF EXISTS %s", r.quote(schema)), nil
	default:
		return "", fmt.Errorf("%s does not support dropping named schemas", r.target)
	}
}

// DropTableWithOptionsDDL renders a dialect-safe, idempotent table drop.
// PostgreSQL CASCADE is explicit so callers can preserve dependency policy in
// their own scheduling layer.
func (r Renderer) DropTableWithOptionsDDL(tableName string, cascade bool) (string, error) {
	if cascade && r.target != "postgres" {
		return "", fmt.Errorf("%s does not support table-drop CASCADE", r.target)
	}
	sql := fmt.Sprintf("DROP TABLE IF EXISTS %s", r.qualify(r.normalize(tableName)))
	if cascade {
		sql += " CASCADE"
	}
	return sql, nil
}

// TruncateTableDDL renders the data-clearing command for one table. SQLite
// deliberately uses DELETE because it has no TRUNCATE statement.
func (r Renderer) TruncateTableDDL(tableName string, cascade bool) (string, error) {
	if cascade && r.target != "postgres" {
		return "", fmt.Errorf("%s does not support truncate CASCADE", r.target)
	}
	table := r.qualify(r.normalize(tableName))
	switch r.target {
	case "postgres":
		sql := "TRUNCATE TABLE " + table
		if cascade {
			sql += " CASCADE"
		}
		return sql, nil
	case "mssql", "mysql", "clickhouse":
		return "TRUNCATE TABLE " + table, nil
	case "sqlite":
		return "DELETE FROM " + table, nil
	default:
		return "", fmt.Errorf("unsupported deterministic DDL target %q", r.target)
	}
}

func (r Renderer) AddColumnDDL(tableName string, col driver.Column, tableColumns []driver.Column) (string, error) {
	def, _, err := r.ColumnDefinition(col, tableColumns)
	if err != nil {
		return "", err
	}
	clause := "ADD COLUMN"
	if r.target == "mssql" {
		clause = "ADD"
	}
	return fmt.Sprintf("ALTER TABLE %s %s %s", r.qualify(r.normalize(tableName)), clause, def), nil
}

func (r Renderer) DropColumnDDL(tableName, colName string) string {
	if r.target == "clickhouse" {
		return fmt.Sprintf("ALTER TABLE %s DROP COLUMN IF EXISTS %s", r.qualify(r.normalize(tableName)), r.quote(r.normalize(colName)))
	}
	return fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", r.qualify(r.normalize(tableName)), r.quote(r.normalize(colName)))
}

// DropConstraintDDL renders a named relational-constraint drop. MySQL uses
// different syntax for each constraint kind, while PostgreSQL and SQL Server
// share ALTER TABLE ... DROP CONSTRAINT. Supported kinds are primary_key,
// unique, foreign_key, and check.
func (r Renderer) DropConstraintDDL(tableName, name, kind string) (string, error) {
	table := r.qualify(r.normalize(tableName))
	constraint := r.quote(r.normalize(name))
	switch r.target {
	case "postgres", "mssql":
		return fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT %s", table, constraint), nil
	case "mysql":
		switch kind {
		case "primary_key":
			return fmt.Sprintf("ALTER TABLE %s DROP PRIMARY KEY", table), nil
		case "unique":
			return fmt.Sprintf("ALTER TABLE %s DROP INDEX %s", table, constraint), nil
		case "foreign_key":
			return fmt.Sprintf("ALTER TABLE %s DROP FOREIGN KEY %s", table, constraint), nil
		case "check":
			return fmt.Sprintf("ALTER TABLE %s DROP CHECK %s", table, constraint), nil
		default:
			return "", fmt.Errorf("unsupported MySQL constraint kind %q", kind)
		}
	default:
		return "", fmt.Errorf("%s does not support dropping named constraints", r.target)
	}
}

func (r Renderer) AlterColumnTypeDDL(tableName string, col driver.Column) (string, error) {
	switch r.target {
	case "postgres":
		typeOnly := col
		typeOnly.IsIdentity = false
		typ, err := r.ColumnType(typeOnly)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s TYPE %s", r.qualify(r.normalize(tableName)), r.quote(r.normalize(col.Name)), typ), nil
	case "mssql":
		typ, err := r.ColumnType(col)
		if err != nil {
			return "", err
		}
		nullability := "NULL"
		if !col.IsNullable {
			nullability = "NOT NULL"
		}
		return fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s %s %s", r.qualify(r.normalize(tableName)), r.quote(r.normalize(col.Name)), typ, nullability), nil
	case "mysql":
		def, _, err := r.ColumnDefinition(col)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("ALTER TABLE %s MODIFY COLUMN %s", r.qualify(r.normalize(tableName)), def), nil
	default:
		return "", fmt.Errorf("unsupported deterministic DDL target %q", r.target)
	}
}

func (r Renderer) AlterColumnNullabilityDDL(tableName string, col driver.Column) (string, error) {
	switch r.target {
	case "postgres":
		action := "DROP NOT NULL"
		if !col.IsNullable {
			action = "SET NOT NULL"
		}
		return fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s %s", r.qualify(r.normalize(tableName)), r.quote(r.normalize(col.Name)), action), nil
	case "mssql", "mysql":
		return r.AlterColumnTypeDDL(tableName, col)
	default:
		return "", fmt.Errorf("unsupported deterministic DDL target %q", r.target)
	}
}

func (r Renderer) DropColumnDefaultDDL(tableName, colName string) string {
	switch r.target {
	case "postgres":
		return fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP DEFAULT", r.qualify(r.normalize(tableName)), r.quote(r.normalize(colName)))
	case "mysql":
		return fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP DEFAULT", r.qualify(r.normalize(tableName)), r.quote(r.normalize(colName)))
	case "mssql":
		schemaPredicate := "s.name = SCHEMA_NAME()"
		if strings.TrimSpace(r.schema) != "" {
			schemaPredicate = fmt.Sprintf("s.name = N'%s'", escapeSQLString(r.schema))
		}
		return fmt.Sprintf(
			"DECLARE @constraintName sysname; SELECT @constraintName = dc.name FROM sys.default_constraints dc JOIN sys.columns c ON c.default_object_id = dc.object_id JOIN sys.tables t ON t.object_id = c.object_id JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE %s AND t.name = N'%s' AND c.name = N'%s'; IF @constraintName IS NOT NULL EXEC(N'ALTER TABLE %s DROP CONSTRAINT ' + QUOTENAME(@constraintName))",
			schemaPredicate,
			escapeSQLString(r.normalize(tableName)),
			escapeSQLString(r.normalize(colName)),
			escapeSQLString(r.qualify(r.normalize(tableName))),
		)
	default:
		return ""
	}
}

func (r Renderer) SetColumnDefaultDDL(tableName string, col driver.Column) (string, error) {
	def, err := r.ColumnDefault(col)
	if err != nil {
		return "", err
	}
	switch r.target {
	case "postgres":
		return fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s SET DEFAULT %s", r.qualify(r.normalize(tableName)), r.quote(r.normalize(col.Name)), def), nil
	case "mysql":
		def = mysqlSetDefaultForm(def)
		return fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s SET DEFAULT %s", r.qualify(r.normalize(tableName)), r.quote(r.normalize(col.Name)), def), nil
	case "mssql":
		name := r.quote(r.normalize("df_" + tableName + "_" + col.Name))
		return fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s DEFAULT %s FOR %s", r.qualify(r.normalize(tableName)), name, def, r.quote(r.normalize(col.Name))), nil
	default:
		return "", fmt.Errorf("unsupported deterministic DDL target %q", r.target)
	}
}

func (r Renderer) mssqlColumnType(col driver.Column, dt string) (string, error) {
	// The hybrid source copy and same-engine target must agree on
	// legacy storage and rounding. Keep normal plan mapping unchanged.
	if r.gapTarget() && r.source == "mssql" {
		switch dt {
		case "datetime", "smalldatetime", "money", "smallmoney", "text", "ntext", "image":
			return strings.ToUpper(dt), nil
		}
	}
	return r.canonicalColumnType(col, dt, "mssql")
}

func (r Renderer) mysqlColumnType(col driver.Column, dt string) (string, error) {
	return r.canonicalColumnType(col, dt, "mysql")
}

func (r Renderer) sqliteColumnType(col driver.Column, dt string) (string, error) {
	return r.canonicalColumnType(col, dt, "sqlite")
}

func (r Renderer) clickhouseColumnType(col driver.Column, dt string) (string, error) {
	if col.IsNullable {
		if composite, ok := clickhouseCompositeType(col.DataType); ok {
			return "", &ClickHouseNullableCompositeError{Type: composite, Column: col.Name}
		}
	}
	typ, err := r.canonicalColumnType(col, dt, "clickhouse")
	if err != nil || !col.IsNullable {
		return typ, err
	}
	if composite, ok := clickhouseCompositeType(typ); ok {
		return "", &ClickHouseNullableCompositeError{Type: composite, Column: col.Name}
	}
	return "Nullable(" + typ + ")", nil
}

// clickhouseCompositeType recognizes top-level composite DDL types that
// ClickHouse forbids inside Nullable(...). Checking both source text and the
// rendered type keeps the guard effective for current Array mappings and any
// future native Map mapping.
func clickhouseCompositeType(typ string) (string, bool) {
	typ = strings.TrimSpace(typ)
	for {
		lower := strings.ToLower(typ)
		for _, wrapper := range []string{"nullable(", "lowcardinality("} {
			if strings.HasPrefix(lower, wrapper) && strings.HasSuffix(typ, ")") {
				typ = strings.TrimSpace(typ[len(wrapper) : len(typ)-1])
				break
			}
		}
		if lower == strings.ToLower(typ) {
			break
		}
	}
	lower := strings.ToLower(typ)
	for _, candidate := range []struct {
		prefix string
		name   string
	}{
		{prefix: "array(", name: "Array"},
		{prefix: "map(", name: "Map"},
	} {
		if strings.HasPrefix(lower, candidate.prefix) {
			return candidate.name, true
		}
	}
	return "", false
}

func (r Renderer) validateClickHousePrimaryKey(t *driver.Table) error {
	for _, key := range t.PrimaryKey {
		keyName := r.normalize(key)
		for _, col := range t.Columns {
			if r.normalize(col.Name) == keyName && col.IsNullable {
				return &ClickHouseNullableKeyError{Column: col.Name}
			}
		}
	}
	return nil
}

// canonicalColumnType maps a source type to the target dialect's DDL type
// through the canonical type IR (#62): the source column is normalized to a
// CanonicalType for the source dialect, then rendered for the target dialect.
// Non-portable (Raw) types fall through to the unknown-type policy.
func (r Renderer) canonicalColumnType(col driver.Column, dt, target string) (string, error) {
	ct := canonical.ToCanonical(dt, driver.MetaOf(col), r.source)
	typ, warnings, err := canonical.FromCanonicalWithWarnings(ct, target, canonical.RenderOpts{IsIdentity: col.IsIdentity})
	if err == nil {
		typ = driver.SQLServerTinyIntDDL(ct, r.source, target, typ)
	}
	switch {
	case errors.Is(err, canonical.ErrUnknownType):
		return r.unknownType(dt)
	case errors.Is(err, canonical.ErrMissingEnumValues):
		// A native ENUM/SET target (MySQL) needs the member list. Preserve the
		// pre-canonical renderer's contract: warn/text_fallback degrade to a
		// sized string instead of failing the whole render; fail surfaces it.
		if r.unknownTypePolicy == "warn" || r.unknownTypePolicy == "text_fallback" {
			return "VARCHAR(255)", nil
		}
		return "", fmt.Errorf("%s column %s is missing allowed values", strings.ToLower(dt), col.Name)
	}
	for _, w := range warnings {
		logMappingWarning(col.Name, r.source, target, typ, w)
	}
	return typ, err
}

func logMappingWarning(column, source, target, rendered string, w canonical.MappingWarning) {
	if source == "" {
		source = "unknown"
	}
	logging.Warn("deterministic type mapper: %s→%s column %s rendered as %s with warning: %s", source, target, column, rendered, w.Reason)
}

func (r Renderer) Expression(expr string, tableColumns []driver.Column) (string, error) {
	return r.expression(expr, tableColumns, false)
}

func (r Renderer) computedExpression(expr string, col driver.Column, colType string, tableColumns []driver.Column) (string, error) {
	return r.expression(expr, tableColumns, r.mysqlComputedConcatUsesStrings(expr, col, colType, tableColumns))
}

func (r Renderer) expression(expr string, tableColumns []driver.Column, forceMySQLStringConcat bool) (string, error) {
	out := strings.TrimSpace(expr)
	out = unwrapDefaultParens(out)
	out = strings.TrimPrefix(strings.TrimSpace(out), "CHECK ")
	out = replaceBracketIdentifiers(out, func(name string) string { return r.quote(r.normalize(name)) })
	out = replaceBacktickIdentifiers(out, func(name string) string { return r.quote(r.normalize(name)) })
	out = stripSQLServerUnicodeStringPrefixes(out)
	out = stripMySQLCharsetStringPrefixes(out)
	out = stripPostgresCasts(out)
	out = rewritePostgresAnyArray(out)
	out = rewriteFunctionNames(out, r.target)
	out = rewritePostgresStringConcat(out, r.target)
	out = r.rewriteBooleanLiterals(out, tableColumns)
	var err error
	out, err = rewriteMySQLRegexpLike(out, r.target)
	if err != nil {
		return "", err
	}
	out, err = rewriteRegexOperators(out, r.target)
	if err != nil {
		return "", err
	}
	if r.target == "mysql" {
		out = rewriteSQLServerStringConcatToConcat(out, forceMySQLStringConcat)
	}
	out = trimExtraTrailingCloseParens(out)
	return out, nil
}

func (r Renderer) mysqlComputedConcatUsesStrings(expr string, col driver.Column, colType string, tableColumns []driver.Column) bool {
	if r.target != "mysql" || !strings.Contains(expr, "+") {
		return false
	}
	if isTextualSourceType(col.DataType) || isTextualSourceType(colType) {
		return true
	}
	for _, tableCol := range tableColumns {
		if !isTextualSourceType(tableCol.DataType) {
			continue
		}
		if expressionReferencesColumn(expr, tableCol.Name) || expressionReferencesColumn(expr, r.normalize(tableCol.Name)) {
			return true
		}
	}
	return false
}

func expressionReferencesColumn(expr, name string) bool {
	name = strings.TrimSpace(name)
	if name == "" {
		return false
	}
	pattern := `(?i)(^|[^A-Za-z0-9_])` + regexp.QuoteMeta(name) + `([^A-Za-z0-9_]|$)`
	return regexp.MustCompile(pattern).MatchString(expr)
}

func (r Renderer) unknownType(dt string) (string, error) {
	switch r.unknownTypePolicy {
	case "warn":
		fallback := r.unknownTypeFallback()
		logging.Warn("deterministic type mapper: unsupported source type %q for %s target; using %s because unknown_type_policy=warn", dt, r.target, fallback)
		return fallback, nil
	case "text_fallback":
		return r.unknownTypeFallback(), nil
	default:
		return "", gaps.NewUnknownTypeError(dt, canonical.ErrUnknownType)
	}
}

func (r Renderer) unknownTypeFallback() string {
	switch r.target {
	case "mssql":
		return "NVARCHAR(MAX)"
	case "mysql":
		return "TEXT"
	case "sqlite":
		return "TEXT"
	case "clickhouse":
		return "String"
	default:
		return "text"
	}
}

// WithSharedProjection enables the bounded cross-engine projections only
// on a hybrid scratch renderer. Name binding follows the same convention.
func (r Renderer) WithSharedProjection() Renderer {
	r.sharedProjection = r.sites != nil && r.source != r.target
	return r
}

func (r Renderer) normalize(name string) string {
	if r.sharedProjection && r.target == "mysql" {
		return driver.FoldMySQLIdentifier(name)
	}
	return driver.NormalizeIdentifier(r.target, name)
}

func (r Renderer) quote(name string) string {
	switch r.target {
	case "postgres":
		return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	case "mssql":
		return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
	case "mysql":
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	case "clickhouse":
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	case "sqlite":
		return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	default:
		return name
	}
}

func (r Renderer) qualify(table string) string {
	if r.schema == "" {
		return r.quote(table)
	}
	return r.quote(r.schema) + "." + r.quote(table)
}

func (r Renderer) qualifyForeignKeyReference(schema, table string) string {
	if strings.TrimSpace(schema) == "" {
		return r.qualify(r.normalize(table))
	}
	return r.quote(r.normalize(schema)) + "." + r.quote(r.normalize(table))
}

func firstColumns(columns [][]driver.Column) []driver.Column {
	if len(columns) == 0 {
		return nil
	}
	return columns[0]
}

func canonicalTarget(target string) string {
	switch strings.ToLower(strings.TrimSpace(target)) {
	case "postgres", "postgresql", "pg":
		return "postgres"
	case "mssql", "sqlserver", "sql-server", "sql_server":
		return "mssql"
	case "mysql", "mariadb", "maria":
		return "mysql"
	case "sqlite", "sqlite3":
		return "sqlite"
	case "clickhouse", "click-house":
		return "clickhouse"
	default:
		// Defer to the driver registry so any alias a driver registers
		// (including future engines) resolves without editing this list.
		return strings.ToLower(driver.Canonicalize(strings.TrimSpace(target)))
	}
}

func normalizeTypeName(dt string) string {
	dt = strings.ToLower(strings.TrimSpace(dt))
	if idx := strings.Index(dt, "("); idx >= 0 {
		return strings.TrimSpace(dt[:idx])
	}
	return dt
}

func (r Renderer) isBooleanColumn(col driver.Column) bool {
	dt := normalizeTypeName(col.DataType)
	if strings.EqualFold(strings.TrimSpace(col.DataType), "tinyint(1)") {
		col.DataType = "tinyint"
		col.DisplayWidth = 1
		dt = "tinyint"
	}
	return canonical.ToCanonical(dt, driver.MetaOf(col), r.source).Kind == canonical.Boolean
}

func boolLiteral(target string, value bool) string {
	switch canonicalTarget(target) {
	case "postgres":
		if value {
			return "true"
		}
		return "false"
	default:
		if value {
			return "1"
		}
		return "0"
	}
}

// referentialAction renders a foreign-key action for the target. SQL Server
// has no RESTRICT keyword: its NO ACTION already refuses the change when a
// referencing row exists, which is what RESTRICT means on MySQL and
// PostgreSQL, so RESTRICT is written as NO ACTION there.
func (r Renderer) referentialAction(rule string) string {
	switch strings.ToUpper(strings.TrimSpace(rule)) {
	case "":
		return ""
	case "RESTRICT":
		if r.target == "mssql" {
			return "NO ACTION"
		}
		return "RESTRICT"
	case "NO ACTION", "CASCADE", "SET NULL", "SET DEFAULT":
		return strings.ToUpper(strings.TrimSpace(rule))
	default:
		return ""
	}
}

func escapeSQLString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

func sqlStringLiteral(s string) string {
	return "'" + escapeSQLString(s) + "'"
}

func isTextualSourceType(dt string) bool {
	switch normalizeTypeName(dt) {
	case "varchar", "nvarchar", "char", "nchar", "text", "ntext", "tinytext", "mediumtext", "longtext", "character", "character varying", "bpchar", "enum", "set":
		return true
	default:
		return false
	}
}

func isJSONSourceType(dt string) bool {
	switch normalizeTypeName(dt) {
	case "json", "jsonb":
		return true
	default:
		return false
	}
}

func isArraySourceType(dt string) bool {
	switch normalizeTypeName(dt) {
	case "array", "_text", "text[]", "_varchar", "varchar[]", "_bpchar", "bpchar[]", "_int2", "int2[]", "_int4", "int4[]", "_int8", "int8[]", "_uuid", "uuid[]":
		return true
	default:
		return false
	}
}

func unwrapDefaultParens(s string) string {
	s = strings.TrimSpace(s)
	for {
		if len(s) < 2 || s[0] != '(' || s[len(s)-1] != ')' {
			return s
		}
		inner := strings.TrimSpace(s[1 : len(s)-1])
		if !balancedParens(inner) {
			return s
		}
		s = inner
	}
}

var (
	postgresCastTypePattern = `(?:character varying|timestamp without time zone|timestamp with time zone|double precision|[a-z_][a-z0-9_]*)(?:\[\])?`
	postgresStringCastRE    = regexp.MustCompile(`(?i)('(?:''|[^'])*')::` + postgresCastTypePattern)
	postgresNumberCastRE    = regexp.MustCompile(`(?i)(\([-+]?[0-9]+(?:\.[0-9]+)?\))::` + postgresCastTypePattern)
	postgresNullCastRE      = regexp.MustCompile(`(?i)\bNULL::` + postgresCastTypePattern)
	postgresParenCastRE     = regexp.MustCompile(`(?i)(\([a-z_][a-z0-9_]*\))::` + postgresCastTypePattern)
)

func stripPostgresCasts(s string) string {
	for {
		next := postgresStringCastRE.ReplaceAllString(s, "$1")
		next = postgresNumberCastRE.ReplaceAllString(next, "$1")
		next = postgresNullCastRE.ReplaceAllString(next, "NULL")
		next = postgresParenCastRE.ReplaceAllString(next, "$1")
		if next == s {
			return s
		}
		s = next
	}
}

func balancedParens(s string) bool {
	depth := 0
	inSingleQuote := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' {
			if inSingleQuote && i+1 < len(s) && s[i+1] == '\'' {
				i++
				continue
			}
			inSingleQuote = !inSingleQuote
			continue
		}
		if inSingleQuote {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return false
			}
		}
	}
	return depth == 0 && !inSingleQuote
}

func trimExtraTrailingCloseParens(s string) string {
	for parenBalance(s) < 0 {
		trimmed := strings.TrimRight(s, " \t\n\r")
		if !strings.HasSuffix(trimmed, ")") {
			return s
		}
		s = trimmed[:len(trimmed)-1] + s[len(trimmed):]
	}
	return s
}

func parenBalance(s string) int {
	depth := 0
	inSingleQuote := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' {
			if inSingleQuote && i+1 < len(s) && s[i+1] == '\'' {
				i++
				continue
			}
			inSingleQuote = !inSingleQuote
			continue
		}
		if inSingleQuote {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
		}
	}
	return depth
}

func replaceBracketIdentifiers(s string, quote func(string) string) string {
	var b strings.Builder
	b.Grow(len(s))
	inSingleQuote := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' {
			b.WriteByte(ch)
			if inSingleQuote && i+1 < len(s) && s[i+1] == '\'' {
				i++
				b.WriteByte(s[i])
				continue
			}
			inSingleQuote = !inSingleQuote
			continue
		}
		if !inSingleQuote && ch == '[' {
			if !startsBracketIdentifier(s, i) {
				b.WriteByte(ch)
				continue
			}
			if end := strings.IndexByte(s[i+1:], ']'); end >= 0 {
				name := s[i+1 : i+1+end]
				b.WriteString(quote(name))
				i += end + 1
				continue
			}
		}
		b.WriteByte(ch)
	}
	return b.String()
}

func startsBracketIdentifier(s string, idx int) bool {
	if idx <= 0 {
		return true
	}
	prev := s[idx-1]
	if (prev >= 'a' && prev <= 'z') ||
		(prev >= 'A' && prev <= 'Z') ||
		(prev >= '0' && prev <= '9') ||
		prev == '_' {
		return false
	}
	return true
}

func replaceBacktickIdentifiers(s string, quote func(string) string) string {
	var b strings.Builder
	b.Grow(len(s))
	inSingleQuote := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' {
			b.WriteByte(ch)
			if inSingleQuote && i+1 < len(s) && s[i+1] == '\'' {
				i++
				b.WriteByte(s[i])
				continue
			}
			inSingleQuote = !inSingleQuote
			continue
		}
		if !inSingleQuote && ch == '`' {
			if end := strings.IndexByte(s[i+1:], '`'); end >= 0 {
				name := strings.ReplaceAll(s[i+1:i+1+end], "``", "`")
				b.WriteString(quote(name))
				i += end + 1
				continue
			}
		}
		b.WriteByte(ch)
	}
	return b.String()
}

func stripSQLServerUnicodeStringPrefixes(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	inSingleQuote := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !inSingleQuote && (ch == 'N' || ch == 'n') && i+1 < len(s) && s[i+1] == '\'' && startsSQLStringPrefix(s, i) {
			b.WriteByte('\'')
			i++
			inSingleQuote = true
			continue
		}
		if ch == '\'' {
			b.WriteByte(ch)
			if inSingleQuote && i+1 < len(s) && s[i+1] == '\'' {
				i++
				b.WriteByte(s[i])
				continue
			}
			inSingleQuote = !inSingleQuote
			continue
		}
		b.WriteByte(ch)
	}
	return b.String()
}

var (
	mysqlEscapedCharsetStringRE = regexp.MustCompile(`(?i)_[a-z0-9]+\\'([^\\]*)\\'`)
	mysqlCharsetStringRE        = regexp.MustCompile(`(?i)_[a-z0-9]+'([^']*)'`)
)

func stripMySQLCharsetStringPrefixes(s string) string {
	out := mysqlEscapedCharsetStringRE.ReplaceAllString(s, `'$1'`)
	out = mysqlCharsetStringRE.ReplaceAllString(out, `'$1'`)
	return out
}

func startsSQLStringPrefix(s string, idx int) bool {
	if idx == 0 {
		return true
	}
	prev := s[idx-1]
	return !((prev >= 'a' && prev <= 'z') || (prev >= 'A' && prev <= 'Z') || (prev >= '0' && prev <= '9') || prev == '_' || prev == '"')
}

func rewriteFunctionNames(expr, target string) string {
	replacements := map[string]string{}
	switch canonicalTarget(target) {
	case "mssql":
		// CURRENT_TIMESTAMP is valid T-SQL (local time) and stays as-is;
		// rewriting it to SYSUTCDATETIME() would silently change local-time
		// semantics to UTC.
		replacements = map[string]string{
			"NOW()":              "SYSDATETIME()",
			"gen_random_uuid()":  "NEWID()",
			"uuid_generate_v4()": "NEWID()",
			"UUID()":             "NEWID()",
		}
	case "mysql":
		replacements = map[string]string{
			"GETDATE()":           "CURRENT_TIMESTAMP",
			"GETUTCDATE()":        "CURRENT_TIMESTAMP",
			"SYSDATETIME()":       "CURRENT_TIMESTAMP",
			"SYSUTCDATETIME()":    "CURRENT_TIMESTAMP",
			"SYSDATETIMEOFFSET()": "CURRENT_TIMESTAMP",
			"NEWID()":             "UUID()",
			"gen_random_uuid()":   "UUID()",
			"uuid_generate_v4()":  "UUID()",
		}
	}
	out := expr
	for from, to := range replacements {
		out = replaceCaseInsensitive(out, from, to)
	}
	return out
}

var ciPatternCache sync.Map // pattern string -> *regexp.Regexp

func replaceCaseInsensitive(s, old, new string) string {
	return cachedRegexp(`(?i)\b`+regexp.QuoteMeta(old)).ReplaceAllString(s, new)
}

func (r Renderer) rewriteBooleanLiterals(expr string, columns []driver.Column) string {
	out := expr
	for _, col := range columns {
		if !r.isBooleanColumn(col) {
			continue
		}
		normalized := driver.NormalizeIdentifier(r.target, col.Name)
		// Cheap pre-check: the patterns below can only match if the column
		// name appears in the expression at all.
		lowerOut := strings.ToLower(out)
		if !strings.Contains(lowerOut, strings.ToLower(col.Name)) && !strings.Contains(lowerOut, strings.ToLower(normalized)) {
			continue
		}
		identifiers := []struct {
			pattern     string
			replacement string
		}{
			{`\b` + regexp.QuoteMeta(col.Name) + `\b`, col.Name},
			{`\b` + regexp.QuoteMeta(normalized) + `\b`, normalized},
			{regexp.QuoteMeta(r.quote(normalized)), r.quote(normalized)},
		}
		// Compiled per use, not cached: these patterns derive from schema
		// column names, so caching them would grow without bound across
		// schemas in long-lived processes. The pre-check above keeps this
		// path rare.
		for _, ident := range identifiers {
			out = regexp.MustCompile(`(?i)`+ident.pattern+`\s*=\s*\(?1\)?`).ReplaceAllString(out, ident.replacement+"="+boolLiteral(r.target, true))
			out = regexp.MustCompile(`(?i)`+ident.pattern+`\s*=\s*\(?0\)?`).ReplaceAllString(out, ident.replacement+"="+boolLiteral(r.target, false))
		}
	}
	return out
}

// cachedRegexp caches compiled patterns. Only call it with patterns drawn
// from a bounded set (e.g. the static function-name rewrites) — schema-derived
// patterns would grow the cache without bound.
func cachedRegexp(pattern string) *regexp.Regexp {
	cached, ok := ciPatternCache.Load(pattern)
	if !ok {
		cached, _ = ciPatternCache.LoadOrStore(pattern, regexp.MustCompile(pattern))
	}
	return cached.(*regexp.Regexp)
}

var pgRegexOperatorRE = regexp.MustCompile(`(\(?\s*(?:[A-Za-z_][A-Za-z0-9_]*|"[^"]+"|\[[^\]]+\]|` + "`[^`]+`" + `)\s*\)?)\s*~\s*('[^']*(?:''[^']*)*')`)

func rewriteRegexOperators(expr, target string) (string, error) {
	target = canonicalTarget(target)
	if target != "mysql" && target != "mssql" {
		return expr, nil
	}
	if !strings.Contains(expr, "~") {
		return expr, nil
	}
	re := pgRegexOperatorRE
	var rewriteErr error
	out := re.ReplaceAllStringFunc(expr, func(match string) string {
		if rewriteErr != nil {
			return match
		}
		parts := re.FindStringSubmatch(match)
		if len(parts) != 3 {
			return match
		}
		operand := strings.Trim(parts[1], "() \t\n\r")
		pattern := parts[2]
		switch target {
		case "mysql":
			return "(" + operand + " REGEXP " + pattern + ")"
		case "mssql":
			if likePattern, ok := regexLiteralToSQLServerLike(pattern); ok {
				return "(" + operand + " LIKE '" + escapeSQLString(likePattern) + "')"
			}
			if isEmailRegexLiteral(pattern) {
				return "(" + operand + " LIKE '%_@_%._%' AND " + operand + " NOT LIKE '% %')"
			}
			rewriteErr = fmt.Errorf("unsupported PostgreSQL regex pattern %s for SQL Server target", pattern)
			return match
		default:
			return match
		}
	})
	if rewriteErr != nil {
		return "", rewriteErr
	}
	return out, nil
}

var postgresAnyArrayRE = regexp.MustCompile(`(?is)\(?\s*(\(?\s*(?:[a-z_][a-z0-9_]*|"[^"]+"|\[[^\]]+\]|` + "`[^`]+`" + `)\s*\)?)\s*=\s*ANY\s*\(\s*\(?\s*ARRAY\[(.*?)\]\s*\)?(?:::` + postgresCastTypePattern + `)?\s*\)`)

func rewritePostgresAnyArray(expr string) string {
	return postgresAnyArrayRE.ReplaceAllStringFunc(expr, func(match string) string {
		parts := postgresAnyArrayRE.FindStringSubmatch(match)
		if len(parts) != 3 {
			return match
		}
		column := strings.TrimSpace(parts[1])
		column = strings.Trim(column, "() \t\n\r")
		values := strings.TrimSpace(parts[2])
		if column == "" || values == "" {
			return match
		}
		return column + " IN (" + values + ")"
	})
}

func rewritePostgresStringConcat(expr, target string) string {
	target = canonicalTarget(target)
	if target != "mssql" && target != "mysql" {
		return expr
	}
	if !strings.Contains(expr, "||") {
		return expr
	}
	parts := collectTopLevelOperatorParts(expr, "||")
	if len(parts) < 2 {
		return expr
	}
	switch target {
	case "mssql":
		return strings.Join(parts, " + ")
	case "mysql":
		return "CONCAT(" + strings.Join(parts, ", ") + ")"
	default:
		return expr
	}
}

func collectTopLevelOperatorParts(expr, op string) []string {
	expr = strings.TrimSpace(unwrapDefaultParens(expr))
	var parts []string
	start := 0
	depth := 0
	inSingleQuote := false
	for i := 0; i < len(expr); i++ {
		ch := expr[i]
		if ch == '\'' {
			if inSingleQuote && i+1 < len(expr) && expr[i+1] == '\'' {
				i++
				continue
			}
			inSingleQuote = !inSingleQuote
			continue
		}
		if inSingleQuote {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 && strings.HasPrefix(expr[i:], op) {
				left := strings.TrimSpace(expr[start:i])
				if left != "" {
					parts = append(parts, collectTopLevelOperatorParts(left, op)...)
				}
				i += len(op) - 1
				start = i + 1
			}
		}
	}
	tail := strings.TrimSpace(expr[start:])
	if tail != "" {
		if strings.Contains(tail, op) {
			nested := collectTopLevelOperatorParts(tail, op)
			if len(nested) > 1 {
				parts = append(parts, nested...)
			} else {
				parts = append(parts, tail)
			}
		} else {
			parts = append(parts, tail)
		}
	}
	return parts
}

var mysqlRegexpLikeRE = regexp.MustCompile(`(?i)regexp_like\s*\(\s*([^,]+?)\s*,\s*('(?:''|[^'])*')\s*\)`)

func rewriteMySQLRegexpLike(expr, target string) (string, error) {
	target = canonicalTarget(target)
	var rewriteErr error
	out := mysqlRegexpLikeRE.ReplaceAllStringFunc(expr, func(match string) string {
		if rewriteErr != nil {
			return match
		}
		parts := mysqlRegexpLikeRE.FindStringSubmatch(match)
		if len(parts) != 3 {
			return match
		}
		switch target {
		case "mysql":
			return "(" + strings.TrimSpace(parts[1]) + " REGEXP " + parts[2] + ")"
		case "mssql":
			likePattern, ok := regexLiteralToSQLServerLike(parts[2])
			if !ok {
				rewriteErr = fmt.Errorf("unsupported MySQL REGEXP_LIKE pattern %s for SQL Server target", parts[2])
				return match
			}
			return "(" + strings.TrimSpace(parts[1]) + " LIKE '" + escapeSQLString(likePattern) + "')"
		default:
			return match
		}
	})
	if rewriteErr != nil {
		return "", rewriteErr
	}
	return out, nil
}

func regexLiteralToSQLServerLike(quoted string) (string, bool) {
	pattern, ok := unquoteSQLString(quoted)
	if !ok || !strings.HasPrefix(pattern, "^") || !strings.HasSuffix(pattern, "$") {
		return "", false
	}
	pattern = strings.TrimSuffix(strings.TrimPrefix(pattern, "^"), "$")
	var b strings.Builder
	for i := 0; i < len(pattern); i++ {
		ch := pattern[i]
		if ch == '[' {
			end := strings.IndexByte(pattern[i+1:], ']')
			if end < 0 {
				return "", false
			}
			token := pattern[i : i+end+2]
			i += end + 1
			repeat := 1
			if i+1 < len(pattern) && pattern[i+1] == '{' {
				close := strings.IndexByte(pattern[i+2:], '}')
				if close < 0 {
					return "", false
				}
				n := 0
				for _, r := range pattern[i+2 : i+2+close] {
					if r < '0' || r > '9' {
						return "", false
					}
					n = n*10 + int(r-'0')
				}
				if n <= 0 {
					return "", false
				}
				repeat = n
				i += close + 2
			}
			for j := 0; j < repeat; j++ {
				b.WriteString(token)
			}
			continue
		}
		if strings.ContainsRune(`\.^$*+?()|{}`, rune(ch)) {
			return "", false
		}
		if ch == '%' || ch == '_' {
			return "", false
		}
		b.WriteByte(ch)
	}
	return b.String(), true
}

func isEmailRegexLiteral(quoted string) bool {
	pattern, ok := unquoteSQLString(quoted)
	if !ok {
		return false
	}
	return pattern == `^[^@\s]+@[^@\s]+\.[^@\s]+$`
}

func unquoteSQLString(quoted string) (string, bool) {
	if len(quoted) < 2 || quoted[0] != '\'' || quoted[len(quoted)-1] != '\'' {
		return "", false
	}
	body := quoted[1 : len(quoted)-1]
	var b strings.Builder
	for i := 0; i < len(body); i++ {
		if body[i] == '\'' {
			if i+1 < len(body) && body[i+1] == '\'' {
				b.WriteByte('\'')
				i++
				continue
			}
			return "", false
		}
		b.WriteByte(body[i])
	}
	return b.String(), true
}

func rewriteSQLServerStringConcatToConcat(expr string, forceStringConcat bool) string {
	// Handles the CRM-style "a + ' ' + b" computed expression without trying
	// to become a SQL parser. Generic expression rendering only fires when a
	// top-level operand is a string literal; computed-column rendering can
	// force it when the result or referenced operands are textual.
	if !strings.Contains(expr, "+") || strings.ContainsAny(expr, "*/") {
		return expr
	}
	parts := splitTopLevel(expr, '+')
	if len(parts) < 2 {
		return expr
	}
	if !forceStringConcat {
		hasStringOperand := false
		for _, p := range parts {
			if strings.HasPrefix(strings.TrimSpace(p), "'") {
				hasStringOperand = true
				break
			}
		}
		if !hasStringOperand {
			return expr
		}
	}
	return "CONCAT(" + strings.Join(parts, ", ") + ")"
}

func splitTopLevel(expr string, sep rune) []string {
	var parts []string
	var b strings.Builder
	depth := 0
	inSingleQuote := false
	for _, r := range expr {
		if r == '\'' {
			inSingleQuote = !inSingleQuote
			b.WriteRune(r)
			continue
		}
		if !inSingleQuote {
			switch r {
			case '(':
				depth++
			case ')':
				if depth > 0 {
					depth--
				}
			default:
				if r == sep && depth == 0 {
					parts = append(parts, strings.TrimSpace(b.String()))
					b.Reset()
					continue
				}
			}
		}
		b.WriteRune(r)
	}
	parts = append(parts, strings.TrimSpace(b.String()))
	return parts
}

func stripOuterCheckParens(expr string) string {
	expr = strings.TrimSpace(expr)
	if strings.HasPrefix(strings.ToUpper(expr), "CHECK") {
		// Only strip the keyword, not identifiers like "checked_in": the next
		// character must end the word.
		rest := expr[5:]
		if rest == "" || rest[0] == '(' || rest[0] == ' ' || rest[0] == '\t' || rest[0] == '\n' || rest[0] == '\r' {
			expr = strings.TrimSpace(rest)
		}
	}
	return unwrapDefaultParens(expr)
}
