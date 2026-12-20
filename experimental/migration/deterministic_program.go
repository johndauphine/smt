package migration

// This file renders a deterministic program: SMT's own renderer output for a
// checked source catalog, as an ordered list of classified statements. It is
// the zero-gap hybrid candidate of decision 6 in
// docs/hybrid-ai-migration-plan.md ("Design: deterministic candidates in
// scratch").
//
// Provenance comes from this code path alone. The program is built here, by
// unexported code, from a Catalog that passed validCatalog and assessFacts.
// No caller passes SQL, a plan or names. The catalog itself is not trusted:
// a Verify reader is caller-implemented and a replay catalog comes from a
// caller's bundle. So the conversion maps every column through a closed set
// of type shapes and never copies native type text into the renderer; every
// expression must parse into a closed expression-IR tree; the renderer runs
// in strict expression mode, which refuses anything the IR cannot render
// instead of falling back to its legacy string rewrites; and every rendered
// statement must have the exact shape its kind produces before anything can
// execute it.

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/johndauphine/smt/internal/ddl"
	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/expr"
	"github.com/johndauphine/smt/internal/fidelity"
	"github.com/johndauphine/smt/internal/logging"
)

// programKind classifies one statement of a deterministic program. The set
// is closed: a program holds tables, indexes (including the unique indexes
// the renderer emits for unique constraints), foreign keys and checks.
// Primary keys are rendered inline in their table's statement.
type programKind string

const (
	programTable   programKind = "table"
	programIndex   programKind = "index"
	programForeign programKind = "foreign_key"
	programCheck   programKind = "check"
)

// maxProgramStatements matches the whole-script grammar's statement limit.
const maxProgramStatements = 1024

// mysqlTableOptions is the only text the renderer places after a MySQL
// table's column list.
const mysqlTableOptions = " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"

// programStatement is one rendered statement. sql carries no trailing
// semicolon. table is the physical target name of the table it creates or
// alters and object the physical name of the object it creates. primary is
// the inline primary key name a table statement must carry ("" for none),
// and ref the physical table a foreign key must reference.
type programStatement struct {
	sql     string
	kind    programKind
	table   string
	object  string
	primary string
	ref     string
}

// deterministicProgram is the renderer's complete output for one catalog and
// target. names holds the physical names the renderer emitted, in the shape
// FreezeNames accepts as overrides, so names are never recomputed elsewhere.
// order lists the physical table names parents first; cleanup drops them in
// reverse.
type deterministicProgram struct {
	source, target string
	statements     []programStatement
	names          []NameBinding
	order          []string

	// Hybrid programs only (hybrid_program.go). gaps lists the sites left
	// to fragments; a skeleton holds placeholders there and never runs; a
	// composed program holds fills, one per gap, and provenance marks
	// where each landed.
	hybrid, skeleton bool
	gaps             []ProgramGap
	fills            map[string]string
	provenance       []FillProvenance
	// columnTypes maps source table and column names to the rendered
	// target type, for the fragment request. Hybrid renders only.
	columnTypes map[string]map[string]string
}

// programMode selects how renderProgram treats expressions outside the
// deterministic scope. The zero value is the deterministic program, which
// refuses them. In hybrid mode, admitted lists the sites hybridAdmission
// accepted and sites collects them as gaps.
type programMode struct {
	admitted map[hybridSite]bool
	sites    *gaps.Sites
}

// script returns the exact bytes the program executes, as one text. Replay
// re-renders a program and compares this text byte for byte.
func (p deterministicProgram) script() string {
	var b strings.Builder
	for _, s := range p.statements {
		b.WriteString(s.sql)
		b.WriteString(";\n")
	}
	return b.String()
}

// renderDeterministicProgram renders catalog c for the target profile. It
// refuses, rather than approximates, anything outside the closed scope
// described at the top of this file. Render options are constants: unknown
// types are refused, the fidelity profile is Legacy (the `smt create`
// default), expressions are strict and the source dialect is the catalog's
// engine.
func renderDeterministicProgram(c Catalog, target EngineProfile) (deterministicProgram, error) {
	p, err := renderProgram(c, target, programMode{})
	if err != nil {
		// Error text quotes catalog names with %q, so it cannot forge lines.
		logging.Debug("deterministic program refused: %v", err)
		return deterministicProgram{}, err
	}
	logging.Debug("deterministic program: %s to %s, %d tables, %d statements", p.source, p.target, len(c.Tables), len(p.statements))
	return p, nil
}

func renderProgram(c Catalog, target EngineProfile, mode programMode) (deterministicProgram, error) {
	source := driver.Canonicalize(c.Engine)
	targetEngine := driver.Canonicalize(target.Engine)
	if !programEngine(source) || !programEngine(targetEngine) {
		return deterministicProgram{}, fmt.Errorf("deterministic programs support only postgres, mssql and mysql")
	}
	target.Engine = targetEngine
	if target.sharedProjection() && (mode.sites == nil || !target.projectionAllowed(c)) {
		return deterministicProgram{}, fmt.Errorf("unsupported shared projection")
	}
	// validCatalog proves the name lists equal what the facts imply, so the
	// names bound below are exactly the names rendered.
	if c.Version != CatalogVersion || !validCatalog(c, source) {
		return deterministicProgram{}, fmt.Errorf("catalog shape is invalid or not a current fact catalog")
	}
	// Hybrid callers ran hybridAdmission, which accepts only findings at
	// admitted gap sites.
	if mode.sites == nil && (len(c.Gaps) != 0 || len(assessFacts(c)) != 0) {
		return deterministicProgram{}, fmt.Errorf("catalog has facts outside the deterministic program scope")
	}

	tables := make([]driver.Table, 0, len(c.Tables))
	indexKinds := make([][]string, 0, len(c.Tables))
	for _, table := range c.Tables {
		t, kinds, err := convertProgramTable(source, targetEngine, table, mode.admitted, target.sharedProjection())
		if err != nil {
			return deterministicProgram{}, fmt.Errorf("table %q: %w", table.Name, err)
		}
		tables = append(tables, t)
		indexKinds = append(indexKinds, kinds)
	}
	// Two source names that fold to one target identifier would land two
	// objects on one target object; refuse before rendering, as create does.
	if err := driver.CheckIdentifierCollisions(targetEngine, tables); err != nil {
		return deterministicProgram{}, err
	}
	// SQL Server refuses cascading cycles and multiple cascade paths; stop
	// with the foreign keys named instead of a late scratch build failure.
	if err := driver.CheckSQLServerCascadePaths(targetEngine, tables); err != nil {
		return deterministicProgram{}, err
	}

	// An empty schema renders every name unqualified. The leased session
	// pins the namespace, so the bytes never embed one.
	renderer, err := ddl.NewRenderer(targetEngine, "", "fail")
	if err != nil {
		return deterministicProgram{}, err
	}
	renderer = renderer.WithSource(source).WithStrictExpressions()
	var columnTypes map[string]map[string]string
	if mode.sites != nil {
		renderer = renderer.WithGaps(mode.sites)
		if target.sharedProjection() {
			renderer = renderer.WithSharedProjection()
		}
		// A hybrid program tells the model each column's target type.
		columnTypes = make(map[string]map[string]string, len(tables))
		for i, t := range tables {
			types := make(map[string]string, len(t.Columns))
			for _, col := range t.Columns {
				if types[col.Name], err = renderer.ColumnType(col); err != nil {
					return deterministicProgram{}, fmt.Errorf("table %q column %q: %w", c.Tables[i].Name, col.Name, err)
				}
			}
			columnTypes[c.Tables[i].Name] = types
		}
	}

	names, err := programNames(c, target, renderer, tables)
	if err != nil {
		return deterministicProgram{}, err
	}
	order, err := programOrder(c, names)
	if err != nil {
		return deterministicProgram{}, err
	}

	p := deterministicProgram{source: source, target: targetEngine, names: names.Names, order: order, columnTypes: columnTypes}
	add := func(s programStatement) error {
		if len(p.statements) >= maxProgramStatements {
			return fmt.Errorf("program exceeds the limit of %d statements", maxProgramStatements)
		}
		s.sql = strings.TrimRight(strings.TrimSpace(s.sql), "; \t\r\n")
		if err := checkProgramStatement(targetEngine, s); err != nil {
			return fmt.Errorf("rendered %s %q on %q: %w", s.kind, s.object, s.table, err)
		}
		p.statements = append(p.statements, s)
		return nil
	}
	lookup := func(kind, table, logical string) string { return programName(names, kind, table, logical) }

	// Statement order follows `smt create`: every table, then indexes,
	// foreign keys and checks, each in catalog order. Hybrid layout runs
	// only after all statements have passed their own kind-specific checks.
	for i := range tables {
		t := &tables[i]
		sql, assessment, err := renderer.CreateTableWithFidelity(t, fidelity.Legacy)
		if err != nil {
			return deterministicProgram{}, fmt.Errorf("rendering table %q: %w", t.Name, err)
		}
		for _, finding := range assessment.Findings {
			logging.Debug("deterministic program: fidelity %s on %q.%q", finding.Code, finding.Object.Table, finding.Object.Column)
		}
		physical := lookup("table", t.Name, t.Name)
		s := programStatement{sql: sql, kind: programTable, table: physical, object: physical}
		if len(t.PrimaryKey) > 0 {
			// The emitted name, which MySQL then replaces with PRIMARY.
			s.primary = renderer.PrimaryKeyName(t)
		}
		if err := add(s); err != nil {
			return deterministicProgram{}, err
		}
	}
	for i := range tables {
		t := &tables[i]
		for j := range t.Indexes {
			idx := &t.Indexes[j]
			sql, err := renderer.CreateIndexDDL(t, idx)
			if err != nil {
				return deterministicProgram{}, fmt.Errorf("rendering index %q: %w", idx.Name, err)
			}
			object := lookup(indexKinds[i][j], t.Name, idx.Name)
			if err := add(programStatement{sql: sql, kind: programIndex, table: lookup("table", t.Name, t.Name), object: object}); err != nil {
				return deterministicProgram{}, err
			}
		}
	}
	for i := range tables {
		t := &tables[i]
		for j := range t.ForeignKeys {
			fk := &t.ForeignKeys[j]
			sql, err := renderer.CreateForeignKeyDDL(t, fk)
			if err != nil {
				return deterministicProgram{}, fmt.Errorf("rendering foreign key %q: %w", fk.Name, err)
			}
			if err := add(programStatement{sql: sql, kind: programForeign, table: lookup("table", t.Name, t.Name),
				object: lookup("constraint", t.Name, fk.Name), ref: lookup("table", fk.RefTable, fk.RefTable)}); err != nil {
				return deterministicProgram{}, err
			}
		}
	}
	for i := range tables {
		t := &tables[i]
		for j := range t.CheckConstraints {
			chk := &t.CheckConstraints[j]
			sql, err := renderer.CreateCheckConstraintDDL(t, chk)
			if err != nil {
				return deterministicProgram{}, fmt.Errorf("rendering check %q: %w", chk.Name, err)
			}
			if err := add(programStatement{sql: sql, kind: programCheck, table: lookup("table", t.Name, t.Name),
				object: lookup("constraint", t.Name, chk.Name)}); err != nil {
				return deterministicProgram{}, err
			}
		}
	}

	if layout := hybridLayouts[targetEngine]; mode.sites != nil && layout != nil {
		p.statements, err = layout(renderer, p)
		if err != nil {
			return deterministicProgram{}, err
		}
	}
	if script := p.script(); len(script) > maxScriptBytes {
		return deterministicProgram{}, fmt.Errorf("program is %d bytes, above the limit of %d", len(script), maxScriptBytes)
	}
	return p, nil
}

func programEngine(engine string) bool {
	return engine == "postgres" || engine == "mssql" || engine == "mysql"
}

// programName looks up a physical name. programNames binds every name the
// renderer can emit, so a miss is a programming error and yields "", which
// checkProgramStatement then refuses.
func programName(names NameMap, kind, table, logical string) string {
	physical, _ := names.lookup(kind, table, logical)
	return physical
}

// Closed native type shapes for numeric columns, per source engine. The
// native text must match one of them entirely; it is matched, never copied.
// Bare decimal and numeric take their precision and scale from the facts.
var (
	mssqlNumericNative    = regexp.MustCompile(`^(tinyint|smallint|int|bigint|decimal|numeric)$`)
	mysqlIntegerNative    = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|bigint)(\([0-9]{1,3}\))?( unsigned)?$`)
	mysqlDecimalNative    = regexp.MustCompile(`^decimal(?:\(([0-9]{1,2}),([0-9]{1,2})\))?( unsigned)?$`)
	postgresIntegerNative = regexp.MustCompile(`^(smallint|integer|int|bigint)$`)
	postgresNumericNative = regexp.MustCompile(`^(?:numeric|decimal)(?:\(([0-9]{1,4}),([0-9]{1,4})\))?$`)
)

// convertProgramTable converts one checked catalog table into the
// renderer's input. Only facts from closed shapes cross over: type names
// come from fixed tables and numbers from parsed integers. Column defaults
// must be a strict numeric literal or NULL, and checks must parse into a
// closed expression tree; the strict renderer then refuses any of them that
// the IR still cannot render. The second result gives, for each index, the
// NameBinding kind its name is bound under: "constraint" for a unique
// constraint (which the renderer emits as a unique index), else "index".
// In hybrid mode, admitted defaults and checks pass through unchanged for
// the renderer to leave as gaps.
func convertProgramTable(source, target string, table Table, admitted map[hybridSite]bool, shared bool) (driver.Table, []string, error) {
	t := driver.Table{Name: table.Name}
	var indexKinds []string
	for i, col := range table.ColumnFacts {
		var generated *expr.Generated
		if admitted != nil && col.Computed != "" {
			var err error
			generated, err = generatedExpression(source, table, col)
			if err != nil {
				return driver.Table{}, nil, err
			}
			col.Computed = ""
			col.StoredComputed = false
		}
		column, err := programColumn(source, col, admitted[hybridSite{gaps.Default, table.Name, col.Name}])
		if err != nil {
			return driver.Table{}, nil, fmt.Errorf("column %q: %w", col.Name, err)
		}
		if columnCheck(source, table, col.Name) != "" {
			if admitted == nil || source != target && !shared {
				return driver.Table{}, nil, fmt.Errorf("text check on %q requires same-engine hybrid verification", col.Name)
			}
			column.CheckCollation = col.Collation
			if shared {
				column.CheckCollation = sharedCollation(target, col.Collation)
			}
		}
		if admitted != nil && col.Identity != nil {
			column.IdentityOptions, err = identityOptions(source, col)
			if err != nil {
				return driver.Table{}, nil, fmt.Errorf("column %q: %w", col.Name, err)
			}
		}
		if generated != nil {
			// Strict pairs keep the native expression, but a target engine
			// can interpret the same arithmetic differently. Apply the same
			// safety check used by adaptSharedColumn without changing the SQL.
			if source != target && !shared {
				if _, err := generated.ProjectGenerated(target); err != nil {
					return driver.Table{}, nil, fmt.Errorf("column %q: %w", col.Name, err)
				}
			}
			column.IsComputed, column.Generation = true, generated
			column.ComputedPersisted = table.ColumnFacts[i].StoredComputed
		}
		if shared {
			if err := adaptSharedColumn(target, &column); err != nil {
				return driver.Table{}, nil, err
			}
		}
		t.Columns = append(t.Columns, column)
	}
	for _, object := range table.Objects {
		switch object.Kind {
		case PrimaryObject:
			if t.PrimaryKey != nil {
				return driver.Table{}, nil, fmt.Errorf("more than one primary key")
			}
			t.PrimaryKey = slices.Clone(object.Columns)
			// SQL Server catalogs record key storage as the definition. The
			// renderer keeps it only when the source is SQL Server too.
			t.PrimaryKeyNonClustered = object.Definition == "NONCLUSTERED"
			for _, name := range object.Columns {
				if i := slices.IndexFunc(t.Columns, func(c driver.Column) bool { return c.Name == name }); i >= 0 {
					t.PKColumns = append(t.PKColumns, t.Columns[i])
				}
			}
		case UniqueObject, UniqueIndexObject, IndexObject:
			// The renderer has no unique-constraint statement in its create
			// path and no descending key parts. Both differences are reported
			// by the scratch comparison, not hidden here.
			t.Indexes = append(t.Indexes, driver.Index{
				Name:        object.Name,
				Columns:     slices.Clone(object.Columns),
				IsUnique:    object.Kind != IndexObject,
				IsClustered: object.Definition == "CLUSTERED",
			})
			kind := "index"
			if object.Kind == UniqueObject {
				kind = "constraint"
			}
			indexKinds = append(indexKinds, kind)
		case ForeignObject:
			// RefSchema stays empty so the reference renders unqualified;
			// assessFacts already proved RefTable is a catalog table.
			t.ForeignKeys = append(t.ForeignKeys, driver.ForeignKey{
				Name:       object.Name,
				Columns:    slices.Clone(object.Columns),
				RefTable:   object.RefTable,
				RefColumns: slices.Clone(object.RefColumns),
				OnDelete:   object.OnDelete,
				OnUpdate:   object.OnUpdate,
			})
		case CheckObject:
			if !admitted[hybridSite{gaps.Check, table.Name, object.Name}] {
				object.Definition = nativeCheckBody(source, object.Definition)
				if !expr.Closed(expr.ParseCheck(object.Definition, source)) {
					return driver.Table{}, nil, fmt.Errorf("check %q is outside the closed expression grammar", object.Name)
				}
			}
			t.CheckConstraints = append(t.CheckConstraints, driver.CheckConstraint{Name: object.Name, Definition: object.Definition})
		default:
			return driver.Table{}, nil, fmt.Errorf("object %q has an unsupported kind", object.Name)
		}
	}
	return t, indexKinds, nil
}

// programColumn maps one column fact through the closed shapes. gapDefault
// marks a default hybridAdmission admitted as a gap site; its text passes
// to the renderer, which leaves it as a gap.
func programColumn(source string, col ColumnFact, gapDefault bool) (driver.Column, error) {
	if col.Computed != "" || col.StoredComputed {
		return driver.Column{}, fmt.Errorf("computed columns are outside the program scope")
	}
	column := driver.Column{
		Name:       col.Name,
		OrdinalPos: col.Ordinal,
		IsNullable: col.Nullable,
		IsIdentity: col.Identity != nil,
	}
	if shape, typed := columnTypedShape(source, col); typed {
		if col.Identity != nil {
			return driver.Column{}, fmt.Errorf("typed columns take no identity")
		}
		if col.HasDefault {
			// assessFacts admits only a literal or clock inside the IR; the
			// renderer translates it as smt create does.
			if _, ok := typedDefault(source, shape, col.Default); !ok {
				return driver.Column{}, fmt.Errorf("typed default is outside the literal and clock scope")
			}
			column.DefaultExpression, column.HasDefault = col.Default, true
		}
		if col.OnUpdateClock {
			if shape.special != "timestamp" || !col.HasDefault {
				return driver.Column{}, fmt.Errorf("unsupported clock on update")
			}
			column.OnUpdateExpression = shape.currentTimestamp()
		}
		return programTypedColumn(source, shape, column)
	}
	if err := programNumericColumn(source, col, &column); err != nil {
		return driver.Column{}, err
	}
	if col.HasDefault && gapDefault {
		column.DefaultExpression, column.HasDefault = col.Default, true
	} else if col.HasDefault {
		// assessFacts admits only a strict number or NULL, optionally in
		// parentheses. Both gates run again here; the text then holds nothing
		// but parentheses, digits, a sign, a point, spaces or NULL.
		if !numericDefault(col.Default) || !expr.Closed(expr.ParseDefault(col.Default, source)) {
			return driver.Column{}, fmt.Errorf("default is outside the closed numeric scope")
		}
		column.DefaultExpression, column.HasDefault = col.Default, true
	}
	return column, nil
}

// programTypedColumn renders a typed shape as the fixed source type name the
// renderer's canonical mapping expects, the same name `smt create`'s readers
// produce for that column.
func programTypedColumn(source string, shape typedShape, column driver.Column) (driver.Column, error) {
	scale := int(shape.timeScale)
	if shape.special != "" {
		column.DataType = shape.specialName(source)
		if shape.members != "" {
			column.EnumValues = strings.Split(shape.members, ",")
		}
		column.MaxLength = int(shape.length)
		if shape.special == "timestamp" {
			column.DatetimePrecision = &scale
		}
		return column, nil
	}
	if shape.kind == Text && shape.neutral {
		// Neutral text keeps its own type and length, as smt create's readers
		// report them: characters for bounded types, -1 for SQL Server MAX and
		// CHARACTER_MAXIMUM_LENGTH for the MySQL text tiers.
		column.DataType = shape.native
		switch {
		case shape.length > 0:
			column.MaxLength = int(shape.length)
		case source == "mssql":
			column.MaxLength = -1
		case source == "mysql":
			column.MaxLength = map[string]int{"tinytext": 255, "text": 65535,
				"mediumtext": 16777215, "longtext": 4294967295}[shape.native]
		}
		return column, nil
	}
	switch shape.kind {
	case Text:
		switch {
		case source == "mssql":
			column.DataType, column.MaxLength = "nvarchar", -1
		case source == "mysql":
			column.DataType = "longtext"
		case shape.length < 0:
			column.DataType = "text"
		default:
			column.DataType, column.MaxLength = "character varying", int(shape.length)
		}
	case Bytes:
		column.DataType = map[string]string{"mssql": "varbinary", "mysql": "longblob", "postgres": "bytea"}[source]
		if source == "mssql" {
			column.MaxLength = -1
		}
	case Date:
		column.DataType = "date"
	case OffsetTimestamp:
		column.DataType = map[string]string{"mssql": "datetimeoffset", "postgres": "timestamp with time zone"}[source]
		if column.DataType == "" {
			return driver.Column{}, fmt.Errorf("offset timestamps have no %s shape", source)
		}
		column.DatetimePrecision = &scale
	case Boolean:
		// The names smt create's readers report; MySQL marks tinyint(1)
		// through DisplayWidth.
		column.DataType = map[string]string{"mssql": "bit", "mysql": "tinyint", "postgres": "boolean"}[source]
		if source == "mysql" {
			column.DisplayWidth = 1
		}
	case Time:
		column.DataType, column.DatetimePrecision = "time", &scale
		if source == "postgres" {
			column.DataType = "time without time zone"
		}
	case LocalTimestamp:
		column.DataType = map[string]string{"mssql": "datetime2", "mysql": "datetime", "postgres": "timestamp without time zone"}[source]
		column.DatetimePrecision = &scale
	default:
		return driver.Column{}, fmt.Errorf("typed shape outside the program scope")
	}
	return column, nil
}

// programNumericColumn matches the native type against the closed numeric
// shapes and takes precision and scale from the checked facts.
func programNumericColumn(source string, col ColumnFact, column *driver.Column) error {
	native := strings.ToLower(strings.TrimSpace(col.NativeType))
	if col.Precision == nil || col.Scale == nil || *col.Precision < 1 || *col.Precision > 1000 ||
		*col.Scale < 0 || *col.Scale > *col.Precision {
		return fmt.Errorf("numeric precision or scale is out of range")
	}
	precision, scale := int(*col.Precision), int(*col.Scale)
	var base string
	switch source {
	case "mssql":
		if !mssqlNumericNative.MatchString(native) || col.Unsigned && native != "tinyint" {
			return fmt.Errorf("numeric type outside the closed shapes")
		}
		base = native
	case "mysql":
		if m := mysqlIntegerNative.FindStringSubmatch(native); m != nil {
			base = m[1]
			// tinyint(1) is MySQL's boolean convention; `smt create` reads it
			// the same way (driver.Column.DisplayWidth).
			if base == "tinyint" && m[2] == "(1)" {
				column.DisplayWidth = 1
			}
			if (m[3] != "") != col.Unsigned {
				return fmt.Errorf("unsigned flag disagrees with the native type")
			}
		} else if m := mysqlDecimalNative.FindStringSubmatch(native); m != nil {
			base = "decimal"
			if m[1] != "" && (!programDigits(m[1], precision) || !programDigits(m[2], scale)) || (m[3] != "") != col.Unsigned {
				return fmt.Errorf("decimal facts disagree with the native type")
			}
		} else {
			return fmt.Errorf("numeric type outside the closed shapes")
		}
		column.IsUnsigned = col.Unsigned
	case "postgres":
		if postgresIntegerNative.MatchString(native) {
			base = native
			if base == "int" {
				base = "integer"
			}
		} else if m := postgresNumericNative.FindStringSubmatch(native); m != nil {
			base = "numeric"
			if m[1] != "" && (!programDigits(m[1], precision) || !programDigits(m[2], scale)) {
				return fmt.Errorf("numeric facts disagree with the native type")
			}
		} else {
			return fmt.Errorf("numeric type outside the closed shapes")
		}
		if col.Unsigned {
			return fmt.Errorf("postgres has no unsigned numeric type")
		}
	}
	column.DataType, column.Precision, column.Scale = base, precision, scale
	return nil
}

func programDigits(text string, want int) bool {
	n, err := strconv.Atoi(text)
	return err == nil && n == want && strconv.Itoa(n) == text
}

// programNames binds the physical names the renderer emits: the target's
// normalized spelling of every catalog name, and for primary keys the name
// the renderer itself reports (Renderer.PrimaryKeyName), or PRIMARY on
// MySQL, which renames every primary key. FreezeNames then enforces
// identifier limits and its collision rules on exactly those names, and the
// program adds the namespaces that only exist because of how the renderer
// emits objects.
//
// SMT's own normalization (PostgreSQL lowercasing, slugging and hash
// truncation of long names) is accepted, because `smt create` applies the
// same rules. Names the server itself would truncate or fold are refused.
func programNames(c Catalog, target EngineProfile, renderer ddl.Renderer, tables []driver.Table) (NameMap, error) {
	normalize := func(name string) string { return driver.NormalizeIdentifier(target.Engine, name) }
	if target.sharedProjection() && target.Engine == "mysql" {
		normalize = driver.FoldMySQLIdentifier
	}
	var bindings []NameBinding
	for i, table := range c.Tables {
		physical := normalize(table.Name)
		if target.Engine == "mysql" && !mysqlTableName.MatchString(physical) {
			return NameMap{}, fmt.Errorf("table %q is outside the MySQL identity name pattern", table.Name)
		}
		// PostgreSQL searches pg_catalog before the first search_path entry
		// whenever pg_catalog is not listed, so an unqualified reference to a
		// table named like a catalog relation (ALTER TABLE "pg_type" ...)
		// would resolve outside the leased namespace. Catalog relations all
		// use the reserved pg_ prefix, so that prefix is refused.
		if target.Engine == "postgres" && strings.HasPrefix(strings.ToLower(physical), "pg_") {
			return NameMap{}, fmt.Errorf("table %q uses the PostgreSQL catalog prefix pg_", table.Name)
		}
		bindings = append(bindings, NameBinding{"table", table.Name, table.Name, physical})
		for _, column := range table.Columns {
			bindings = append(bindings, NameBinding{"column", table.Name, column, normalize(column)})
		}
		for _, constraint := range table.Constraints {
			physical := normalize(constraint)
			for _, object := range table.Objects {
				if object.Name == constraint && object.Kind == PrimaryObject {
					physical = renderer.PrimaryKeyName(&tables[i])
					if target.Engine == "mysql" {
						physical = "PRIMARY"
					}
				}
			}
			bindings = append(bindings, NameBinding{"constraint", table.Name, constraint, physical})
		}
		for _, object := range table.Objects {
			if object.Kind == IndexObject || object.Kind == UniqueIndexObject {
				bindings = append(bindings, NameBinding{"index", table.Name, object.Name, normalize(object.Name)})
			}
		}
	}
	names, err := FreezeNames(c, target, bindings)
	if err != nil {
		return NameMap{}, fmt.Errorf("rendered names: %w", err)
	}
	// The renderer's normalization must be the identity on every bound name,
	// or the quoted text in a statement would differ from the binding.
	for _, b := range names.Names {
		if b.Physical != "PRIMARY" && normalize(b.Physical) != b.Physical {
			return NameMap{}, fmt.Errorf("rendered name %q is not stable under target normalization", b.Physical)
		}
	}
	if err := programNamespaces(c, target.Engine, names); err != nil {
		return NameMap{}, err
	}
	return names, nil
}

// programNamespaces adds the collision rules that follow from where each
// engine keeps the objects the renderer emits, beyond FreezeNames. Unique
// constraints render as unique indexes, so they are indexes here.
//   - PostgreSQL: tables, indexes and the index that backs each primary key
//     share one relation namespace per schema (pg_class); constraint names
//     are unique per table. Names are quoted, so comparison is exact.
//   - SQL Server: tables and the primary key, foreign key and check
//     constraints share sys.objects, one namespace per schema; index names,
//     including the primary key's backing index, are unique per table.
//   - MySQL: index names are unique per table and PRIMARY is reserved for
//     the primary key; foreign key and check names are unique per schema,
//     and they are treated here as one namespace. A foreign key may create
//     an index under its own name, so that name is also kept free among
//     the table's indexes.
//
// SQL Server and MySQL compare case-insensitively under the collations the
// labs use, so names are folded there. A refusal here is conservative: the
// alternative is a database rejection in the middle of the program.
func programNamespaces(c Catalog, engine string, names NameMap) error {
	fold := func(name string) string {
		if engine == "postgres" {
			return name
		}
		return strings.ToLower(name)
	}
	claim := func(set map[string]bool, name, what, table string) error {
		key := fold(name)
		if set[key] {
			return fmt.Errorf("physical name collision for %s %q on table %q", what, name, table)
		}
		set[key] = true
		return nil
	}
	schema := make(map[string]bool)
	if engine != "mysql" {
		for _, table := range c.Tables {
			physical := programName(names, "table", table.Name, table.Name)
			if err := claim(schema, physical, "table", table.Name); err != nil {
				return err
			}
		}
	}
	for _, table := range c.Tables {
		indexes := make(map[string]bool)
		constraints := make(map[string]bool)
		for _, object := range table.Objects {
			switch object.Kind {
			case UniqueObject, IndexObject, UniqueIndexObject:
				kind := "index"
				if object.Kind == UniqueObject {
					kind = "constraint"
				}
				physical := programName(names, kind, table.Name, object.Name)
				switch engine {
				case "postgres":
					if err := claim(schema, physical, "index", table.Name); err != nil {
						return err
					}
					if object.Kind == UniqueObject {
						if err := claim(constraints, physical, "constraint", table.Name); err != nil {
							return err
						}
					}
				case "mysql":
					if strings.EqualFold(physical, "PRIMARY") {
						return fmt.Errorf("MySQL reserves the index name PRIMARY (%q on %q)", object.Name, table.Name)
					}
					fallthrough
				default:
					if err := claim(indexes, physical, "index", table.Name); err != nil {
						return err
					}
				}
			case PrimaryObject:
				physical := programName(names, "constraint", table.Name, object.Name)
				switch engine {
				case "postgres":
					if err := claim(schema, physical, "primary key index", table.Name); err != nil {
						return err
					}
					if err := claim(constraints, physical, "constraint", table.Name); err != nil {
						return err
					}
				case "mssql":
					if err := claim(schema, physical, "constraint", table.Name); err != nil {
						return err
					}
					// The key's backing index takes the same name in the
					// table's index namespace.
					if err := claim(indexes, physical, "primary key index", table.Name); err != nil {
						return err
					}
				}
			case ForeignObject, CheckObject:
				physical := programName(names, "constraint", table.Name, object.Name)
				set := schema
				if engine == "postgres" {
					set = constraints
				}
				if err := claim(set, physical, "constraint", table.Name); err != nil {
					return err
				}
				// MySQL creates an index named after a foreign key when no
				// existing index can support it, so the name is also kept
				// free in the table's index namespace.
				if engine == "mysql" && object.Kind == ForeignObject {
					if err := claim(indexes, physical, "foreign key index", table.Name); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// programOrder returns the physical table names parents first, from the
// catalog's foreign keys. Cycles are refused, as the grammar refuses them.
func programOrder(c Catalog, names NameMap) ([]string, error) {
	logical := make([]string, 0, len(c.Tables))
	for _, table := range c.Tables {
		logical = append(logical, table.Name)
	}
	order, err := dependencyOrder(logical, func(name string) []string {
		table, _ := c.table(name)
		var parents []string
		for _, object := range table.Objects {
			if object.Kind == ForeignObject {
				parents = append(parents, object.RefTable)
			}
		}
		return parents
	})
	if err != nil {
		return nil, err
	}
	for i, name := range order {
		order[i] = programName(names, "table", name, name)
	}
	return order, nil
}

// errProgramLexical marks a statement that failed the post-render check.
var errProgramLexical = errors.New("statement failed the program lexical check")

// foreignKeyActions is the closed tail the renderer may place after a
// foreign key's referenced columns.
var foreignKeyActions = regexp.MustCompile(`^( ON DELETE (CASCADE|SET NULL|SET DEFAULT|RESTRICT|NO ACTION))?( ON UPDATE (CASCADE|SET NULL|SET DEFAULT|RESTRICT|NO ACTION))?$`)

// programQuote quotes an identifier the way the renderer does on engine.
func programQuote(engine, name string) string {
	switch engine {
	case "mssql":
		return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
	case "mysql":
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	default:
		return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	}
}

// checkProgramStatement is the post-render check. The statement must be
// exactly one statement of its kind for its own table and object:
//   - the lexical scan finds no separator, comment, dollar sign or
//     backslash outside literals and quoted identifiers, and every literal
//     and quoted identifier is closed;
//   - it begins with the exact unqualified prefix its kind produces;
//   - the parenthesis that prefix opens closes at a fixed place: the end of
//     the statement for indexes and checks, before MySQL's fixed table
//     options for tables, and before the referenced table, its columns and
//     a closed set of actions for foreign keys;
//   - a table with a primary key carries the renderer's own name for it.
//
// Backslashes are refused everywhere because their meaning inside literals
// differs between engines and settings. One consequence: a MySQL target
// refuses any check literal holding a newline, tab or backslash, because
// the renderer escapes those characters with backslashes.
func checkProgramStatement(engine string, s programStatement) error {
	if s.table == "" || s.object == "" || s.sql == "" || !utf8.ValidString(s.sql) {
		return fmt.Errorf("%w: empty name or text", errProgramLexical)
	}
	if err := scanProgramText(engine, s.sql); err != nil {
		return err
	}
	q := func(name string) string { return programQuote(engine, name) }
	var prefixes []string
	switch s.kind {
	case programTable:
		prefixes = []string{"CREATE TABLE " + q(s.table) + " ("}
	case programIndex:
		on := " ON " + q(s.table) + " ("
		prefixes = []string{"CREATE INDEX " + q(s.object) + on, "CREATE UNIQUE INDEX " + q(s.object) + on}
		if engine == "mssql" {
			// SQL Server to SQL Server keeps a clustered index's storage.
			prefixes = append(prefixes, "CREATE CLUSTERED INDEX "+q(s.object)+on, "CREATE UNIQUE CLUSTERED INDEX "+q(s.object)+on)
		}
	case programForeign:
		prefixes = []string{"ALTER TABLE " + q(s.table) + " ADD CONSTRAINT " + q(s.object) + " FOREIGN KEY ("}
	case programCheck:
		prefixes = []string{"ALTER TABLE " + q(s.table) + " ADD CONSTRAINT " + q(s.object) + " CHECK ("}
	default:
		return fmt.Errorf("%w: unknown statement kind", errProgramLexical)
	}
	i := slices.IndexFunc(prefixes, func(p string) bool { return strings.HasPrefix(s.sql, p) })
	if i < 0 {
		return fmt.Errorf("%w: unexpected statement prefix", errProgramLexical)
	}
	closing, err := matchProgramParen(engine, s.sql, len(prefixes[i])-1)
	if err != nil {
		return err
	}
	tail := s.sql[closing+1:]
	switch s.kind {
	case programTable:
		if tail != "" && (engine != "mysql" || tail != mysqlTableOptions) {
			return fmt.Errorf("%w: unexpected text after the column list", errProgramLexical)
		}
		primary := "CONSTRAINT " + q(s.primary) + " PRIMARY KEY ("
		// SQL Server to SQL Server keeps a NONCLUSTERED primary key.
		nonclustered := engine == "mssql" && strings.Contains(s.sql[:closing], "CONSTRAINT "+q(s.primary)+" PRIMARY KEY NONCLUSTERED (")
		if s.primary != "" && !strings.Contains(s.sql[:closing], primary) && !nonclustered {
			return fmt.Errorf("%w: primary key name differs from the bound name", errProgramLexical)
		}
	case programIndex, programCheck:
		if tail != "" {
			return fmt.Errorf("%w: unexpected text after the closing parenthesis", errProgramLexical)
		}
	case programForeign:
		reference := " REFERENCES " + q(s.ref) + " ("
		if s.ref == "" || !strings.HasPrefix(tail, reference) {
			return fmt.Errorf("%w: foreign key references an unexpected table", errProgramLexical)
		}
		end, err := matchProgramParen(engine, tail, len(reference)-1)
		if err != nil {
			return err
		}
		if !foreignKeyActions.MatchString(tail[end+1:]) {
			return fmt.Errorf("%w: unexpected foreign key actions", errProgramLexical)
		}
	}
	return nil
}

// scanProgramText walks the statement, skipping literals and quoted
// identifiers, and refuses statement separators, comments and dollar signs
// (PostgreSQL dollar quoting) outside them.
func scanProgramText(engine, sql string) error {
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		switch {
		case ch == '\\' || ch == 0:
			return fmt.Errorf("%w: backslash or NUL at byte %d", errProgramLexical, i)
		case ch == ';':
			return fmt.Errorf("%w: statement separator at byte %d", errProgramLexical, i)
		case ch == '$':
			return fmt.Errorf("%w: dollar sign at byte %d", errProgramLexical, i)
		case ch == '-' && i+1 < len(sql) && sql[i+1] == '-',
			ch == '/' && i+1 < len(sql) && sql[i+1] == '*',
			ch == '#' && engine == "mysql":
			return fmt.Errorf("%w: comment at byte %d", errProgramLexical, i)
		default:
			if closing, quoted := programQuoteClose(engine, ch); quoted {
				end, err := closeQuoted(sql, i+1, closing)
				if err != nil {
					return fmt.Errorf("%w: quoted text at byte %d: %v", errProgramLexical, i, err)
				}
				i = end
			}
		}
	}
	return nil
}

// programQuoteClose reports whether ch opens a literal or quoted identifier
// on engine, and the byte that closes it.
func programQuoteClose(engine string, ch byte) (byte, bool) {
	switch {
	case ch == '\'' || ch == '"':
		return ch, true
	case ch == '`' && engine == "mysql":
		return '`', true
	case ch == '[' && engine == "mssql":
		return ']', true
	}
	return 0, false
}

// closeQuoted returns the index of the byte that closes a quoted run opened
// before start. A doubled closing byte is an escaped one. A backslash or NUL
// inside the run, or a run that never closes, is an error.
func closeQuoted(sql string, start int, closing byte) (int, error) {
	for j := start; j < len(sql); j++ {
		switch sql[j] {
		case '\\', 0:
			return 0, fmt.Errorf("backslash or NUL inside quotes")
		case closing:
			if j+1 < len(sql) && sql[j+1] == closing {
				j++
				continue
			}
			return j, nil
		}
	}
	return 0, fmt.Errorf("unterminated quote")
}

// matchProgramParen returns the index of the parenthesis that closes the
// one at open, counting only parentheses outside literals and quoted
// identifiers. The text must already have passed scanProgramText.
func matchProgramParen(engine, sql string, open int) (int, error) {
	if open < 0 || open >= len(sql) || sql[open] != '(' {
		return 0, fmt.Errorf("%w: missing opening parenthesis", errProgramLexical)
	}
	depth := 0
	for i := open; i < len(sql); i++ {
		ch := sql[i]
		if closing, quoted := programQuoteClose(engine, ch); quoted {
			end, err := closeQuoted(sql, i+1, closing)
			if err != nil {
				return 0, fmt.Errorf("%w: %v", errProgramLexical, err)
			}
			i = end
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i, nil
			}
		}
	}
	return 0, fmt.Errorf("%w: unbalanced parentheses", errProgramLexical)
}
