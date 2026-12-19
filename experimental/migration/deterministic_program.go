package migration

// This file renders a deterministic program: SMT's own renderer output for a
// checked source catalog, as an ordered list of classified statements. It is
// the zero-gap hybrid candidate of decision 6 in
// docs/hybrid-ai-migration-plan.md ("Design: deterministic candidates in
// scratch").
//
// Provenance comes from this code path alone. The program is built here, by
// unexported code, from a Catalog that passed assessFacts. No caller passes
// SQL, a plan or names. The catalog itself is not trusted: a Verify reader is
// caller-implemented and a replay catalog comes from a caller's bundle. So
// the conversion maps every column through a closed set of type shapes,
// never copies native type text into the renderer, refuses any expression
// that is not a closed expression-IR tree (which keeps the renderer off its
// legacy string-rewrite fallback), and checks each rendered statement
// lexically before anything can execute it.

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/johndauphine/smt/internal/ddl"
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

// programStatement is one rendered statement. sql carries no trailing
// semicolon. table is the physical target name of the table it creates or
// alters; object is the physical name of the object it creates.
type programStatement struct {
	sql    string
	kind   programKind
	table  string
	object string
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
// default) and the source dialect is the catalog's engine.
func renderDeterministicProgram(c Catalog, target EngineProfile) (deterministicProgram, error) {
	source := driver.Canonicalize(c.Engine)
	targetEngine := driver.Canonicalize(target.Engine)
	if !programEngine(source) || !programEngine(targetEngine) {
		return deterministicProgram{}, fmt.Errorf("deterministic programs support only postgres, mssql and mysql")
	}
	target.Engine = targetEngine
	if len(c.Gaps) != 0 || len(assessFacts(c)) != 0 {
		return deterministicProgram{}, fmt.Errorf("catalog has facts outside the deterministic program scope")
	}
	if len(c.Tables) == 0 {
		return deterministicProgram{}, fmt.Errorf("catalog has no tables")
	}

	tables := make([]driver.Table, 0, len(c.Tables))
	for _, table := range c.Tables {
		t, err := convertProgramTable(source, table)
		if err != nil {
			return deterministicProgram{}, fmt.Errorf("table %q: %w", table.Name, err)
		}
		tables = append(tables, t)
	}
	// Two source names that fold to one target identifier would land two
	// objects on one target object; refuse before rendering, as create does.
	if err := driver.CheckIdentifierCollisions(targetEngine, tables); err != nil {
		return deterministicProgram{}, err
	}

	names, err := programNames(c, target)
	if err != nil {
		return deterministicProgram{}, err
	}
	order, err := programOrder(c, names)
	if err != nil {
		return deterministicProgram{}, err
	}

	// An empty schema renders every name unqualified. The leased session
	// pins the namespace, so the bytes never embed one.
	renderer, err := ddl.NewRenderer(targetEngine, "", "fail")
	if err != nil {
		return deterministicProgram{}, err
	}
	renderer = renderer.WithSource(source)
	p := deterministicProgram{source: source, target: targetEngine, names: names.Names, order: order}
	add := func(kind programKind, table, object, sql string) error {
		sql = strings.TrimRight(strings.TrimSpace(sql), "; \t\r\n")
		if err := checkProgramStatement(targetEngine, kind, table, object, sql); err != nil {
			return fmt.Errorf("rendered %s %q on %q: %w", kind, object, table, err)
		}
		p.statements = append(p.statements, programStatement{sql: sql, kind: kind, table: table, object: object})
		return nil
	}

	// Statement order follows `smt create`: every table, then indexes,
	// foreign keys and checks, each in catalog order.
	for i := range tables {
		t := &tables[i]
		sql, assessment, err := renderer.CreateTableWithFidelity(t, fidelity.Legacy)
		if err != nil {
			return deterministicProgram{}, fmt.Errorf("rendering table %q: %w", t.Name, err)
		}
		for _, finding := range assessment.Findings {
			logging.Debug("deterministic program: fidelity %s on %s.%s", finding.Code, finding.Object.Table, finding.Object.Column)
		}
		if err := add(programTable, programName(names, "table", t.Name, t.Name), programName(names, "table", t.Name, t.Name), sql); err != nil {
			return deterministicProgram{}, err
		}
	}
	for i := range tables {
		t := &tables[i]
		physical := programName(names, "table", t.Name, t.Name)
		for j := range t.Indexes {
			idx := &t.Indexes[j]
			sql, err := renderer.CreateIndexDDL(t, idx)
			if err != nil {
				return deterministicProgram{}, fmt.Errorf("rendering index %q: %w", idx.Name, err)
			}
			if err := add(programIndex, physical, driver.NormalizeIdentifier(targetEngine, idx.Name), sql); err != nil {
				return deterministicProgram{}, err
			}
		}
	}
	for i := range tables {
		t := &tables[i]
		physical := programName(names, "table", t.Name, t.Name)
		for j := range t.ForeignKeys {
			fk := &t.ForeignKeys[j]
			sql, err := renderer.CreateForeignKeyDDL(t, fk)
			if err != nil {
				return deterministicProgram{}, fmt.Errorf("rendering foreign key %q: %w", fk.Name, err)
			}
			if err := add(programForeign, physical, programName(names, "constraint", t.Name, fk.Name), sql); err != nil {
				return deterministicProgram{}, err
			}
		}
	}
	for i := range tables {
		t := &tables[i]
		physical := programName(names, "table", t.Name, t.Name)
		for j := range t.CheckConstraints {
			chk := &t.CheckConstraints[j]
			sql, err := renderer.CreateCheckConstraintDDL(t, chk)
			if err != nil {
				return deterministicProgram{}, fmt.Errorf("rendering check %q: %w", chk.Name, err)
			}
			if err := add(programCheck, physical, programName(names, "constraint", t.Name, chk.Name), sql); err != nil {
				return deterministicProgram{}, err
			}
		}
	}

	if len(p.statements) > maxProgramStatements {
		return deterministicProgram{}, fmt.Errorf("program has %d statements, above the limit of %d", len(p.statements), maxProgramStatements)
	}
	if script := p.script(); len(script) > maxScriptBytes {
		return deterministicProgram{}, fmt.Errorf("program is %d bytes, above the limit of %d", len(script), maxScriptBytes)
	}
	logging.Debug("deterministic program: %s to %s, %d tables, %d statements", source, targetEngine, len(tables), len(p.statements))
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
var (
	mssqlNumericNative    = regexp.MustCompile(`^(tinyint|smallint|int|bigint|decimal|numeric)$`)
	mysqlIntegerNative    = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|bigint)(\([0-9]{1,3}\))?( unsigned)?$`)
	mysqlDecimalNative    = regexp.MustCompile(`^decimal(?:\(([0-9]{1,2}),([0-9]{1,2})\))?( unsigned)?$`)
	postgresIntegerNative = regexp.MustCompile(`^(smallint|integer|bigint)$`)
	postgresNumericNative = regexp.MustCompile(`^(?:numeric|decimal)(?:\(([0-9]{1,4}),([0-9]{1,4})\))?$`)
)

// convertProgramTable converts one checked catalog table into the renderer's input.
// Only facts from closed shapes cross over: type names come from fixed
// tables, numbers from parsed integers, and expressions only when they are
// closed expression-IR trees made of a strict numeric literal or NULL.
func convertProgramTable(source string, table Table) (driver.Table, error) {
	t := driver.Table{Name: table.Name}
	for _, col := range table.ColumnFacts {
		column, err := programColumn(source, col)
		if err != nil {
			return driver.Table{}, fmt.Errorf("column %q: %w", col.Name, err)
		}
		t.Columns = append(t.Columns, column)
	}
	for _, object := range table.Objects {
		switch object.Kind {
		case PrimaryObject:
			if t.PrimaryKey != nil {
				return driver.Table{}, fmt.Errorf("more than one primary key")
			}
			t.PrimaryKey = slices.Clone(object.Columns)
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
				Name:     object.Name,
				Columns:  slices.Clone(object.Columns),
				IsUnique: object.Kind != IndexObject,
			})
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
			if !expr.Closed(expr.ParseCheck(object.Definition, source)) {
				return driver.Table{}, fmt.Errorf("check %q is outside the closed expression grammar", object.Name)
			}
			t.CheckConstraints = append(t.CheckConstraints, driver.CheckConstraint{Name: object.Name, Definition: object.Definition})
		default:
			return driver.Table{}, fmt.Errorf("object %q has an unsupported kind", object.Name)
		}
	}
	return t, nil
}

// programColumn maps one column fact through the closed shapes.
func programColumn(source string, col ColumnFact) (driver.Column, error) {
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
		if col.HasDefault || col.Identity != nil {
			return driver.Column{}, fmt.Errorf("typed columns take no default or identity")
		}
		return programTypedColumn(source, shape, column)
	}
	if err := programNumericColumn(source, col, &column); err != nil {
		return driver.Column{}, err
	}
	if col.HasDefault {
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
// renderer's canonical mapping expects.
func programTypedColumn(source string, shape typedShape, column driver.Column) (driver.Column, error) {
	scale := int(shape.timeScale)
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
	case Time:
		if source != "postgres" {
			return driver.Column{}, fmt.Errorf("time columns are a postgres shape only")
		}
		column.DataType, column.DatetimePrecision = "time without time zone", &scale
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
		if !mssqlNumericNative.MatchString(native) || col.Unsigned {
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
// normalized spelling of every catalog name, and for primary keys the
// renderer's own "pk_<table>" name, or PRIMARY on MySQL. FreezeNames then
// enforces identifier limits and collision rules on exactly those names.
func programNames(c Catalog, target EngineProfile) (NameMap, error) {
	normalize := func(name string) string { return driver.NormalizeIdentifier(target.Engine, name) }
	var bindings []NameBinding
	for _, table := range c.Tables {
		physical := normalize(table.Name)
		if target.Engine == "mysql" && !mysqlTableName.MatchString(physical) {
			return NameMap{}, fmt.Errorf("table %q is outside the MySQL identity name pattern", table.Name)
		}
		bindings = append(bindings, NameBinding{"table", table.Name, table.Name, physical})
		for _, column := range table.Columns {
			bindings = append(bindings, NameBinding{"column", table.Name, column, normalize(column)})
		}
		for _, constraint := range table.Constraints {
			physical := normalize(constraint)
			for _, object := range table.Objects {
				if object.Name == constraint && object.Kind == PrimaryObject {
					physical = normalize("pk_" + table.Name)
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
	// FreezeNames refuses names the server would truncate; the renderer's
	// own normalization must also be the identity on every bound name, or
	// the quoted text in a statement would differ from the binding.
	for _, b := range names.Names {
		if b.Physical != "PRIMARY" && normalize(b.Physical) != b.Physical {
			return NameMap{}, fmt.Errorf("rendered name %q is not stable under target normalization", b.Physical)
		}
	}
	return names, nil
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

// checkProgramStatement is the post-render check. The statement must begin
// with the exact unqualified prefix its kind produces for its own table and
// object, and must hold exactly one statement: no semicolon, comment or
// backslash outside literals and quoted identifiers, and every literal and
// quoted identifier closed. Backslashes are refused everywhere because their
// meaning inside literals differs between engines and settings.
func checkProgramStatement(engine string, kind programKind, table, object, sql string) error {
	if table == "" || object == "" || sql == "" || !utf8.ValidString(sql) {
		return fmt.Errorf("%w: empty name or text", errProgramLexical)
	}
	quote := func(name string) string {
		switch engine {
		case "mssql":
			return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
		case "mysql":
			return "`" + strings.ReplaceAll(name, "`", "``") + "`"
		default:
			return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
		}
	}
	var prefixes []string
	switch kind {
	case programTable:
		prefixes = []string{"CREATE TABLE " + quote(table) + " ("}
	case programIndex:
		on := " ON " + quote(table) + " ("
		prefixes = []string{"CREATE INDEX " + quote(object) + on, "CREATE UNIQUE INDEX " + quote(object) + on}
	case programForeign:
		prefixes = []string{"ALTER TABLE " + quote(table) + " ADD CONSTRAINT " + quote(object) + " FOREIGN KEY ("}
	case programCheck:
		prefixes = []string{"ALTER TABLE " + quote(table) + " ADD CONSTRAINT " + quote(object) + " CHECK ("}
	default:
		return fmt.Errorf("%w: unknown statement kind", errProgramLexical)
	}
	if !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(sql, p) }) {
		return fmt.Errorf("%w: unexpected statement prefix", errProgramLexical)
	}
	return scanProgramText(engine, sql)
}

// scanProgramText walks the statement, skipping literals and quoted
// identifiers, and refuses statement separators and comments outside them.
func scanProgramText(engine, sql string) error {
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		switch {
		case ch == '\\' || ch == 0:
			return fmt.Errorf("%w: backslash or NUL at byte %d", errProgramLexical, i)
		case ch == ';':
			return fmt.Errorf("%w: statement separator at byte %d", errProgramLexical, i)
		case ch == '-' && i+1 < len(sql) && sql[i+1] == '-',
			ch == '/' && i+1 < len(sql) && sql[i+1] == '*',
			ch == '#' && engine == "mysql":
			return fmt.Errorf("%w: comment at byte %d", errProgramLexical, i)
		case ch == '\'' || ch == '"' || ch == '`' && engine == "mysql" || ch == '[' && engine == "mssql":
			closing := ch
			if ch == '[' {
				closing = ']'
			}
			end, ok := closeQuoted(sql, i+1, closing)
			if !ok {
				return fmt.Errorf("%w: unterminated quote at byte %d", errProgramLexical, i)
			}
			i = end
		}
	}
	return nil
}

// closeQuoted returns the index of the byte that closes a quoted run opened
// before start. A doubled closing byte is an escaped one. Backslashes inside
// the run are refused by returning false.
func closeQuoted(sql string, start int, closing byte) (int, bool) {
	for j := start; j < len(sql); j++ {
		switch sql[j] {
		case '\\', 0:
			return 0, false
		case closing:
			if j+1 < len(sql) && sql[j+1] == closing {
				j++
				continue
			}
			return j, true
		}
	}
	return 0, false
}
