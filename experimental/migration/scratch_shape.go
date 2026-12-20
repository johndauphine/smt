package migration

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/johndauphine/smt/internal/ddl"
	"github.com/johndauphine/smt/internal/ddl/gaps"

	"github.com/johndauphine/smt/internal/logging"
)

type numericShape struct {
	bits, precision, scale int
	unsigned               bool
}

func numericColumnShape(engine string, col ColumnFact) (numericShape, error) {
	native := strings.ToLower(strings.TrimSpace(col.NativeType))
	kind := native
	if i := strings.IndexAny(kind, "( "); i >= 0 {
		kind = kind[:i]
	}
	var shape numericShape
	switch kind {
	case "tinyint":
		shape.bits = 8
	case "smallint":
		shape.bits = 16
	case "mediumint":
		shape.bits = 24
	case "integer", "int":
		shape.bits = 32
	case "bigint":
		shape.bits = 64
	case "numeric", "decimal":
		if col.Precision == nil || col.Scale == nil || *col.Precision < 1 || *col.Precision > 38 ||
			*col.Scale < 0 || *col.Scale > *col.Precision {
			return numericShape{}, fmt.Errorf("incomplete or unsupported decimal declaration")
		}
		shape.precision, shape.scale = int(*col.Precision), int(*col.Scale)
	default:
		return numericShape{}, fmt.Errorf("unsupported numeric declaration")
	}
	shape.unsigned = col.Unsigned || engine == "mssql" && kind == "tinyint"
	return shape, nil
}

func numericTypeSQL(engine string, col ColumnFact) (string, error) {
	shape, err := numericColumnShape(engine, col)
	if err != nil {
		return "", err
	}
	var name string
	switch shape.bits {
	case 0:
		name = fmt.Sprintf("DECIMAL(%d,%d)", shape.precision, shape.scale)
	case 8:
		name = "TINYINT"
	case 16:
		name = "SMALLINT"
	case 24:
		name = "MEDIUMINT"
	case 32:
		name = "INT"
	case 64:
		name = "BIGINT"
	}
	if shape.unsigned && engine == "mysql" {
		name += " UNSIGNED"
	}
	return name, nil
}

func identitySQL(engine string, id *IdentityFact) (string, error) {
	if id == nil {
		return "", nil
	}
	if !validInteger(id.Seed) || !validInteger(id.Increment) || canonicalNumber(id.Increment) == "0" || id.Cycle {
		return "", fmt.Errorf("unsupported identity options")
	}
	switch engine {
	case "mysql":
		if id.Mode == "by_default" && id.Seed == "1" && id.Increment == "1" && id.Min == "" && id.Max == "" && id.Cache == "" {
			return " AUTO_INCREMENT", nil
		}
	case "mssql":
		if id.Mode == "identity" {
			return " IDENTITY(" + id.Seed + "," + id.Increment + ")", nil
		}
	case "postgres":
		if (id.Mode == "always" || id.Mode == "by_default") && validInteger(id.Min) && validInteger(id.Max) && validInteger(id.Cache) {
			mode := strings.ToUpper(strings.ReplaceAll(id.Mode, "_", " "))
			return fmt.Sprintf(" GENERATED %s AS IDENTITY (START WITH %s INCREMENT BY %s MINVALUE %s MAXVALUE %s CACHE %s)",
				mode, id.Seed, id.Increment, id.Min, id.Max, id.Cache), nil
		}
	}
	return "", fmt.Errorf("identity semantics outside the source reproduction subset")
}

// renderSourceCopy renders the reference source copy of a catalog inside
// the deterministic scope as one script, which the whole-script grammar
// then parses like any candidate.
func renderSourceCopy(c Catalog, names NameMap) (string, error) {
	statements, _, err := renderSourceStatements(c, names, false)
	if err != nil {
		return "", err
	}
	out := make([]string, 0, len(statements))
	for _, s := range statements {
		out = append(out, s.sql+";")
	}
	return strings.Join(out, "\n"), nil
}

// renderSourceStatements renders the reference source copy as statements,
// with the physical table names in dependency order. In hybrid mode the
// catalog must pass hybridAdmission, and each admitted default or check
// expression is placed verbatim inside SMT's own DEFAULT (...) or
// CHECK (...): it passed the fragment grammar in the source dialect.
func renderSourceStatements(c Catalog, names NameMap, hybrid bool) ([]programStatement, []string, error) {
	if c.Version != CatalogVersion || names.Profile.Engine != c.Engine {
		return nil, nil, fmt.Errorf("source reproduction requires a versioned complete supported catalog")
	}
	var admitted map[hybridSite]bool
	if hybrid {
		var err error
		if admitted, err = hybridAdmission(c); err != nil {
			return nil, nil, fmt.Errorf("source reproduction: %w", err)
		}
	} else if len(c.Gaps) != 0 || len(assessFacts(c)) != 0 {
		return nil, nil, fmt.Errorf("source reproduction requires a versioned complete supported catalog")
	}
	d := dialectFor(c.Engine)
	var tableNames []string
	for _, table := range c.Tables {
		tableNames = append(tableNames, table.Name)
	}
	order, err := dependencyOrder(tableNames, func(n string) []string {
		var refs []string
		table, _ := c.table(n)
		for _, o := range table.Objects {
			if o.Kind == ForeignObject {
				refs = append(refs, o.RefTable)
			}
		}
		return refs
	})
	if err != nil {
		return nil, nil, err
	}
	physical := func(kind, table, logical string) string {
		name, _ := names.lookup(kind, table, logical)
		return name
	}
	quote := func(kind, table, logical string) string {
		physical, _ := names.lookup(kind, table, logical)
		return d.QuoteIdentifier(physical)
	}
	columns := func(table string, cols []string, desc []bool) string {
		var result []string
		for i, name := range cols {
			col := quote("column", table, name)
			if i < len(desc) && desc[i] {
				col += " DESC"
			}
			result = append(result, col)
		}
		return "(" + strings.Join(result, ", ") + ")"
	}
	var out, indexes []programStatement
	var tables []string
	for _, name := range order {
		tables = append(tables, physical("table", name, name))
		table, _ := c.table(name)
		var fields []string
		for _, col := range table.ColumnFacts {
			kind, err := scratchTypeSQL(c.Engine, col)
			if err != nil {
				return nil, nil, err
			}
			if col.Computed != "" {
				if !hybrid {
					return nil, nil, fmt.Errorf("generated columns require hybrid mode")
				}
				g, err := generatedExpression(c.Engine, table, col)
				if err != nil {
					return nil, nil, err
				}
				bind := func(n string) string { return quote("column", name, n) }
				field, err := g.Definition(c.Engine, bind(col.Name), kind, col.StoredComputed, col.Nullable, bind)
				if err != nil {
					return nil, nil, err
				}
				fields = append(fields, field)
				continue
			}
			identity, err := identitySQL(c.Engine, col.Identity)
			if err != nil {
				return nil, nil, err
			}
			field := quote("column", name, col.Name) + " " + kind + identity
			if columnCheck(c.Engine, table, col.Name) != "" {
				if !hybrid {
					return nil, nil, fmt.Errorf("text check on %q requires hybrid mode", col.Name)
				}
				clause, ok := ddl.ScratchCheckCollation(c.Engine, col.Collation)
				if !ok {
					return nil, nil, fmt.Errorf("cannot preserve check collation on %q", col.Name)
				}
				field += clause
			} else if shape, ok := columnTypedShape(c.Engine, col); ok && shape.kind == Text && shape.special == "" {
				switch c.Engine {
				case "mssql":
					field += " COLLATE " + sqlServerTextCollation
				case "mysql":
					if shape.neutral && shape.length > 0 {
						// A bounded neutral source keeps its character set,
						// so keys and rows keep their byte widths.
						charset, collation := mysqlBinaryCollation(col)
						field += " CHARACTER SET " + charset + " COLLATE " + collation
						break
					}
					field += " CHARACTER SET utf8mb4 COLLATE " + mysqlTextCollation
				case "postgres":
					// A wide VARCHAR is admitted only in its neutral domain.
					// Preserve that domain when rebuilding the source.
					if !hybrid || !shape.neutral || shape.length <= maxTypedValueBytes || col.Collation != "other:default" {
						field += ` COLLATE pg_catalog."C"`
					}
				}
			}
			if !col.Nullable {
				field += " NOT NULL"
			} else {
				field += " NULL"
			}
			shape, typed := columnTypedShape(c.Engine, col)
			switch {
			case col.HasDefault && admitted[hybridSite{gaps.Default, name, col.Name}]:
				field += " DEFAULT (" + strings.TrimSpace(col.Default) + ")"
			case col.HasDefault && typed:
				class, ok := typedDefault(c.Engine, shape, col.Default)
				if !ok {
					return nil, nil, fmt.Errorf("typed default is outside the literal and clock scope")
				}
				value, err := typedDefaultSQL(c.Engine, shape, class)
				if err != nil {
					return nil, nil, err
				}
				field += " DEFAULT " + value
				if col.OnUpdateClock {
					field += " ON UPDATE " + shape.currentTimestamp()
				}
			case col.HasDefault:
				value, err := normalizeDefault(c.Engine, col.Default)
				if err != nil {
					return nil, nil, err
				}
				field += " DEFAULT " + value
			}
			fields = append(fields, field)
		}
		for _, obj := range table.Objects {
			object := "CONSTRAINT " + quote("constraint", name, obj.Name) + " "
			switch obj.Kind {
			case PrimaryObject:
				// MySQL fixes the name of a primary key to PRIMARY. Using
				// its bound name remains harmless, and read-back checks it.
				object += "PRIMARY KEY " + scratchKeyStorage(c.Engine, obj) + columns(name, obj.Columns, obj.Desc)
			case UniqueObject:
				object += "UNIQUE " + scratchKeyStorage(c.Engine, obj) + columns(name, obj.Columns, obj.Desc)
			case ForeignObject:
				object += "FOREIGN KEY " + columns(name, obj.Columns, nil) + " REFERENCES " +
					quote("table", obj.RefTable, obj.RefTable) + " " + columns(obj.RefTable, obj.RefColumns, nil)
				object += " ON DELETE " + obj.OnDelete + " ON UPDATE " + obj.OnUpdate
			case CheckObject:
				if admitted[hybridSite{gaps.Check, name, obj.Name}] {
					object += "CHECK (" + strings.TrimSpace(obj.Definition) + ")"
					break
				}
				check, err := parseCatalogCheck(c.Engine, table, obj.Definition)
				if err != nil {
					// Closed predicates outside the numeric term grammar
					// (text lists, booleans) are rebuilt from the IR with
					// the bound scratch names; anything else still refuses.
					text, ok := irCheckSQL(c.Engine, table, obj.Definition, func(col string) (string, bool) {
						return quote("column", name, col), true
					})
					if !ok {
						return nil, nil, err
					}
					object += "CHECK (" + text + ")"
					break
				}
				var parts []string
				for _, term := range check {
					parts = append(parts, quote("column", name, term.column)+" "+term.op+" "+term.number)
				}
				object += "CHECK (" + strings.Join(parts, " AND ") + ")"
			case IndexObject, UniqueIndexObject:
				if c.Engine == "mysql" {
					if obj.Kind != IndexObject {
						return nil, nil, fmt.Errorf("unsupported MySQL unique index")
					}
					fields = append(fields, "INDEX "+quote("index", name, obj.Name)+" "+columns(name, obj.Columns, obj.Desc))
					continue
				}
				unique := ""
				if obj.Kind == UniqueIndexObject {
					unique = "UNIQUE "
				}
				indexes = append(indexes, programStatement{
					sql: "CREATE " + unique + scratchKeyStorage(c.Engine, obj) + "INDEX " + quote("index", name, obj.Name) + " ON " +
						quote("table", name, name) + " " + columns(name, obj.Columns, obj.Desc),
					kind: programIndex, table: physical("table", name, name), object: physical("index", name, obj.Name)})
				continue
			default:
				return nil, nil, fmt.Errorf("unsupported source side object")
			}
			fields = append(fields, object)
		}
		created := physical("table", name, name)
		out = append(out, programStatement{sql: "CREATE TABLE " + quote("table", name, name) + " (" + strings.Join(fields, ", ") + ")",
			kind: programTable, table: created, object: created})
	}
	return append(out, indexes...), tables, nil
}

func scratchKeyStorage(engine string, obj CatalogObject) string {
	if engine == "mssql" && (obj.Definition == "CLUSTERED" || obj.Definition == "NONCLUSTERED") {
		return obj.Definition + " "
	}
	return ""
}

type checkTerm struct{ column, op, number string }

// Check constraints currently use a conjunction of local column/numeric
// comparisons. Read-back uses the same tokenizer and handles engine-added
// parentheses without treating stored SQL as executable.
func parseCatalogCheck(engine string, table Table, definition string) ([]checkTerm, error) {
	tokens, err := lexScratchDDL(engine, definition)
	if err != nil {
		return nil, err
	}
	p := scratchParser{tokens: tokens, engine: engine}
	p.take("CHECK")
	terms, err := p.readCheckTerms(table.Columns, 0)
	if err != nil || p.i != len(tokens) {
		return nil, fmt.Errorf("unsupported native check expression")
	}
	return terms, nil
}

func (p *scratchParser) readCheckTerms(columns []string, depth int) ([]checkTerm, error) {
	if depth >= maxDDLDepth {
		return nil, p.invalid("check expression depth exceeded")
	}
	var terms []checkTerm
	for {
		if p.take("(") {
			part, err := p.readCheckTerms(columns, depth+1)
			if err != nil {
				return nil, err
			}
			if err := p.expect(")"); err != nil {
				return nil, err
			}
			terms = append(terms, part...)
		} else {
			column, err := p.identifier()
			if err != nil || !slices.Contains(columns, column) {
				return nil, p.invalid("check column is missing")
			}
			var op string
			for _, candidate := range []string{"=", "<>", "<", ">", "<=", ">="} {
				if p.take(candidate) {
					op = candidate
					break
				}
			}
			value, err := p.numericOperand(depth + 1)
			if err != nil || op == "" || value == "null" {
				return nil, p.invalid("unsupported check comparison")
			}
			terms = append(terms, checkTerm{column, op, value})
		}
		if !p.take("AND") {
			return terms, nil
		}
	}
}

func normalizeDefault(engine, raw string) (string, error) {
	tokens, err := lexScratchDDL(engine, raw)
	if err != nil {
		return "", err
	}
	p := scratchParser{tokens: tokens, engine: engine}
	value, err := p.numericOperand(0)
	if err != nil || p.i != len(tokens) {
		return "", fmt.Errorf("unsupported default expression")
	}
	return value, nil
}

type comparisonColumn struct {
	Name, Default          string
	TypedDeclaration       string `json:",omitempty"`
	CheckCollation         string `json:",omitempty"`
	Generated              string `json:",omitempty"`
	Stored                 bool   `json:",omitempty"`
	OnUpdateClock          bool   `json:",omitempty"`
	Nullable, HasDefault   bool
	Bits, Precision, Scale int
	Unsigned               bool
	Identity               nativeIdentity
}

type nativeIdentity struct {
	Mode, Seed, Increment, Min, Max, Cache string
}

type comparisonObject struct {
	Name, Kind, RefTable, OnUpdate, OnDelete string
	Columns, RefColumns, Checks              []string
	Descending                               []bool
	Enabled, Trusted, Deferred               bool
	Clustered                                bool
}

type comparisonTable struct {
	Name    string
	Columns []comparisonColumn
	Objects []comparisonObject
}

// comparisonShape projects a catalog onto the shape scratch read-back is
// compared on. exempt, keyed by projected (physical) names, lists hybrid
// gap sites: their default or check expression is not compared, since the
// behavioural suite judges it, but the default's presence and the check's
// existence, name and columns still are.
func comparisonShape(c Catalog, project func(kind, table, name string) (string, bool), paired bool, exempt map[hybridSite]bool) ([]comparisonTable, error) {
	return comparisonShapeFor(c, project, paired, exempt, false)
}

func comparisonShapeFor(c Catalog, project func(kind, table, name string) (string, bool), paired bool, exempt map[hybridSite]bool, shared bool) ([]comparisonTable, error) {
	var result []comparisonTable
	for _, t := range c.Tables {
		physical, ok := project("table", t.Name, t.Name)
		if !ok {
			return nil, fmt.Errorf("scratch table has no name binding")
		}
		table := comparisonTable{Name: physical}
		for _, col := range t.ColumnFacts {
			n, ok := project("column", t.Name, col.Name)
			if !ok {
				return nil, fmt.Errorf("scratch column has no name binding")
			}
			var shape numericShape
			var err error
			v := comparisonColumn{Name: n, Nullable: col.Nullable, HasDefault: col.HasDefault, OnUpdateClock: col.OnUpdateClock}
			if col.Computed != "" {
				g, err := generatedExpression(c.Engine, t, col)
				if err != nil {
					return nil, err
				}
				if shared {
					// Canonical spelling for equivalent concatenation and literal casts.
					g, err = g.ProjectGenerated("mysql")
					if err != nil {
						return nil, err
					}
				}
				bound := true
				v.Generated = g.SQL(func(name string) string {
					physical, found := project("column", t.Name, name)
					bound = bound && found
					return strconv.Quote(physical)
				})
				if !bound {
					return nil, fmt.Errorf("unbound generated expression")
				}
				v.Stored = col.StoredComputed
			}
			if domain, typed := columnTypedShape(c.Engine, col); typed {
				if columnCheck(c.Engine, t, col.Name) != "" {
					v.CheckCollation = col.Collation
					if c.Engine == "postgres" {
						// A database-local "default" alone cannot identify the
						// locale used for case conversion and regex classes.
						i := slices.IndexFunc(c.Settings, func(s Setting) bool { return s.Name == "lc_collate" })
						if i < 0 || c.Settings[i].Value == "" {
							return nil, fmt.Errorf("missing PostgreSQL check locale")
						}
						v.CheckCollation += ":" + c.Settings[i].Value
					}
				}
				v.TypedDeclaration, err = scratchTypeSQL(c.Engine, col)
				if paired {
					// Compare the allowlisted storage domain, preserving temporal
					// precision. Collations outside the binary shapes and the
					// neutral allowlist never become typed shapes.
					v.TypedDeclaration = fmt.Sprintf("%s(%d,%d)", domain.kind, domain.length, domain.timeScale)
					if domain.special != "" {
						v.TypedDeclaration = domain.special + ":" + v.TypedDeclaration
					}
				}
			} else {
				shape, err = numericColumnShape(c.Engine, col)
				v.Bits, v.Precision, v.Scale, v.Unsigned = shape.bits, shape.precision, shape.scale, shape.unsigned
			}
			if err != nil {
				return nil, err
			}
			if domain, typed := columnTypedShape(c.Engine, col); typed && col.HasDefault {
				// Compare the engine-neutral class; a default outside it is
				// also a catalog finding, which fails the comparison.
				v.Default = "unsupported"
				if shared {
					v.Default = sharedReadDefault(c.Engine, domain, col)
				}
				if class, ok := typedDefault(c.Engine, domain, col.Default); ok {
					v.Default = class.label
					if !paired && c.Engine == "mssql" && class.clock {
						native, err := typedDefaultSQL(c.Engine, domain, class)
						if err != nil {
							return nil, err
						}
						v.Default += ":" + native
					}
				}
			} else if col.HasDefault && !exempt[hybridSite{gaps.Default, physical, n}] {
				v.Default, err = normalizeDefault(c.Engine, col.Default)
				if err != nil {
					return nil, err
				}
			}
			if id := col.Identity; id != nil {
				v.Identity = nativeIdentity{id.Mode, canonicalNumber(id.Seed), canonicalNumber(id.Increment), id.Min, id.Max, id.Cache}
				if paired && (c.Engine == "mssql" || c.Engine == "postgres") {
					// Owner decision (phase 5): across SQL Server and
					// PostgreSQL the identity mode is not compared. The renderer
					// writes PostgreSQL GENERATED BY DEFAULT for a SQL Server
					// IDENTITY (pass criterion 5), and SQL Server has only
					// IDENTITY for either PostgreSQL mode. The modes differ only
					// for explicit-id inserts, which a behaviour case catches.
					v.Identity.Mode = "generated"
					lo, hi := identityLimits(shape.bits, strings.HasPrefix(v.Identity.Increment, "-"))
					if c.Engine == "mssql" || (v.Identity.Min == lo && v.Identity.Max == hi && v.Identity.Cache == "1") {
						v.Identity.Min, v.Identity.Max, v.Identity.Cache = "", "", ""
					}
				}
			}
			table.Columns = append(table.Columns, v)
		}
		for _, obj := range t.Objects {
			kind := "constraint"
			if obj.Kind == IndexObject || obj.Kind == UniqueIndexObject {
				kind = "index"
			}
			name, ok := project(kind, t.Name, obj.Name)
			objectKind := string(obj.Kind)
			if obj.Kind == UniqueObject || obj.Kind == UniqueIndexObject {
				// Owner decision (phase 5): a unique constraint and a unique
				// index on the same table and columns compare as equivalent.
				// The deterministic renderer has no unique-constraint
				// statement, so it writes every unique constraint as a unique
				// index of the same name; uniqueness is enforced the same
				// way. The name may be bound under either kind.
				objectKind = "unique"
				if !ok {
					other := map[string]string{"constraint": "index", "index": "constraint"}[kind]
					name, ok = project(other, t.Name, obj.Name)
				}
			}
			if !ok {
				return nil, fmt.Errorf("scratch side object has no name binding: %s %q on %q", obj.Kind, obj.Name, t.Name)
			}
			v := comparisonObject{Name: name, Kind: objectKind, OnUpdate: obj.OnUpdate, OnDelete: obj.OnDelete,
				Enabled: obj.Enabled, Trusted: obj.Trusted, Deferred: obj.Deferrable}
			if !paired {
				v.Clustered = c.Engine == "mssql" && obj.Definition == "CLUSTERED"
			}
			for i, col := range obj.Columns {
				n, ok := project("column", t.Name, col)
				if !ok {
					return nil, fmt.Errorf("scratch side object column has no binding")
				}
				v.Columns = append(v.Columns, n)
				v.Descending = append(v.Descending, i < len(obj.Desc) && obj.Desc[i])
			}
			if obj.Kind == ForeignObject {
				if obj.RefSchema != c.Profile.Namespace {
					return nil, fmt.Errorf("scratch foreign key points outside its namespace")
				}
				v.RefTable, ok = project("table", obj.RefTable, obj.RefTable)
				if !ok {
					return nil, fmt.Errorf("scratch foreign table has no binding")
				}
				for _, col := range obj.RefColumns {
					n, ok := project("column", obj.RefTable, col)
					if !ok {
						return nil, fmt.Errorf("scratch foreign key column has no binding")
					}
					v.RefColumns = append(v.RefColumns, n)
				}
				// The subset has immediate foreign keys. MySQL reports the
				// equivalent immediate rule as RESTRICT in some versions.
				if paired {
					if v.OnUpdate == "RESTRICT" {
						v.OnUpdate = "NO ACTION"
					}
					if v.OnDelete == "RESTRICT" {
						v.OnDelete = "NO ACTION"
					}
				}
			}
			if obj.Kind == CheckObject && !exempt[hybridSite{gaps.Check, physical, name}] {
				terms, err := parseCatalogCheck(c.Engine, t, obj.Definition)
				if err != nil {
					// The same IR fallback as the copy, compared on its
					// canonical form with projected names, so engines that
					// store an equivalent predicate differently agree.
					text, ok := irCheckCanonical(c.Engine, t, obj.Definition, func(col string) (string, bool) {
						return project("column", t.Name, col)
					})
					if !ok {
						return nil, err
					}
					v.Checks = append(v.Checks, "expr:"+text)
					slices.Sort(v.Checks)
					table.Objects = append(table.Objects, v)
					continue
				}
				// Terms are written in the IR fallback's canonical form, so
				// a predicate one engine stores inside the term grammar and
				// another outside it (PostgreSQL adds "::numeric") compares
				// equal.
				var parts []string
				for _, term := range terms {
					n, ok := project("column", t.Name, term.column)
					if !ok {
						return nil, fmt.Errorf("scratch check column has no binding")
					}
					parts = append(parts, termCanonical(n, term))
				}
				v.Checks = append(v.Checks, "expr:"+joinCanonical("and", parts))
				slices.Sort(v.Checks)
			}
			table.Objects = append(table.Objects, v)
		}
		slices.SortFunc(table.Objects, func(a, b comparisonObject) int { return strings.Compare(a.Kind+" "+a.Name, b.Kind+" "+b.Name) })
		result = append(result, table)
	}
	slices.SortFunc(result, func(a, b comparisonTable) int { return strings.Compare(a.Name, b.Name) })
	return result, nil
}

func identityLimits(bits int, negative bool) (string, string) {
	if bits < 2 || bits > 64 {
		return "", ""
	}
	limit := uint64(1) << (bits - 1)
	if negative {
		return "-" + strconv.FormatUint(limit, 10), "-1"
	}
	return "1", strconv.FormatUint(limit-1, 10)
}

// compareScratchCatalog compares a scratch read-back with the source
// catalog under names. admitted lists a hybrid rehearsal's gap sites in
// source names (nil otherwise); see comparisonShape.
func compareScratchCatalog(source, actual Catalog, names NameMap, paired bool, admitted map[hybridSite]bool) (Build, error) {
	key := jsonDigest(actual)
	exempt := exemptSites(admitted, names)
	shared := paired && names.Profile.sharedProjection()
	if shared {
		if actual.Engine != names.Profile.Engine || !sharedEnvironment(actual) || !names.Profile.projectionAllowed(source) {
			return Build{Fidelity: FidelityDifference, CatalogKey: key, Detail: "invalid shared projection"}, nil
		}
		actual = sharedReadback(actual, names)
	}
	for _, finding := range actual.Gaps {
		// The read-back of an exempt default is a finding by design.
		if finding.Reason == "default_expression_outside_numeric_scope" && exempt[hybridSite{gaps.Default, finding.Table, finding.Object}] {
			continue
		}
		logging.Debug("unsupported scratch metadata %q on %q.%q", finding.Reason, finding.Table, finding.Object)
		return Build{Fidelity: FidelityDifference, CatalogKey: key, Detail: "target catalog contains unsupported metadata"}, nil
	}
	if !paired && (source.Profile.Version != actual.Profile.Version || !slices.Equal(source.Settings, actual.Settings)) {
		return Build{Fidelity: FidelityDifference, CatalogKey: key, Detail: "target environment or version differs"}, nil
	}
	want, err := comparisonShapeFor(source, names.lookup, paired, exempt, shared)
	if err != nil {
		return Build{}, err
	}
	got, err := comparisonShapeFor(actual, func(kind, table, physical string) (string, bool) {
		ok := slices.ContainsFunc(names.Names, func(n NameBinding) bool {
			t, _ := names.lookup("table", n.Table, n.Table)
			return n.Kind == kind && t == table && n.Physical == physical
		})
		return physical, ok
	}, paired, exempt, shared)
	if err != nil {
		logging.Debug("target read-back shape: %v", err)
		return Build{Fidelity: FidelityDifference, CatalogKey: key, Detail: "target objects do not match the frozen catalog"}, nil
	}
	if paired && source.Profile.Engine != actual.Profile.Engine {
		acceptWidening(want, got)
		if shared {
			projectSharedShape(source, actual, names, want, got)
		}
	}
	if jsonDigest(want) != jsonDigest(got) {
		return Build{Fidelity: FidelityDifference, CatalogKey: key, Detail: shapeDifference(want, got)}, nil
	}
	return Build{Fidelity: FidelityPass, CatalogKey: key}, nil
}

// exemptSites projects admitted gap sites onto physical names under names.
// A site without a binding projects to an empty name and exempts nothing.
func exemptSites(admitted map[hybridSite]bool, names NameMap) map[hybridSite]bool {
	if len(admitted) == 0 {
		return nil
	}
	out := make(map[hybridSite]bool, len(admitted))
	for site := range admitted {
		kind := "column"
		if site.kind == gaps.Check {
			kind = "constraint"
		}
		table, tableOK := names.lookup("table", site.table, site.table)
		name, siteOK := names.lookup(kind, site.table, site.site)
		if tableOK && siteOK {
			out[hybridSite{site.kind, table, name}] = true
		}
	}
	return out
}

// unsignedDigits and signedDigits are the decimal digits of the largest
// magnitude an integer of each width holds: 255 or 127, 65535 or 32768,
// 16777215 or 8388608, 4294967295 or 2147483648, and
// 18446744073709551615 or 9223372036854775808.
var (
	unsignedDigits = map[int]int{8: 3, 16: 5, 24: 8, 32: 10, 64: 20}
	signedDigits   = map[int]int{8: 3, 16: 5, 24: 7, 32: 10, 64: 19}
)

// acceptWidening applies the owner's equivalence decision for cross-engine
// runs: where SMT's renderer deliberately writes a wider target column, and
// the observed column holds every value of the expected one, the expected
// shape is replaced by the observed one so the widening is not reported as
// a difference. It covers integers (MySQL INT UNSIGNED as bigint, BIGINT
// UNSIGNED as numeric(20,0), signed TINYINT as smallint) and text (MySQL
// TINYTEXT as an unbounded or longer text column). A column that cannot
// hold the whole range or length keeps its expected shape and still
// differs.
//
// The rule accepts that the target admits values the source rejected,
// such as negative numbers or longer strings; the behaviour suite still
// reports a case that probes them. It applies only between different
// engines: a same-engine run must keep the exact type. Tables and columns
// are matched by position and name, as shapeDifference reports them; any
// mismatch leaves the shapes untouched.
func acceptWidening(want, got []comparisonTable) {
	if len(want) != len(got) {
		return
	}
	for i := range want {
		if want[i].Name != got[i].Name || len(want[i].Columns) != len(got[i].Columns) {
			continue
		}
		for j := range want[i].Columns {
			w, g := &want[i].Columns[j], got[i].Columns[j]
			if w.Name != g.Name || *w == g {
				continue
			}
			if w.TypedDeclaration != "" || g.TypedDeclaration != "" {
				if textHolds(w.TypedDeclaration, g.TypedDeclaration) {
					logging.Debug("column %q.%q: text accepted as widened target", want[i].Name, w.Name)
					w.TypedDeclaration = g.TypedDeclaration
				}
				continue
			}
			if integerHolds(*w, g) {
				logging.Debug("column %q.%q: %d-bit integer accepted as widened target", want[i].Name, w.Name, w.Bits)
				w.Bits, w.Precision, w.Scale, w.Unsigned = g.Bits, g.Precision, g.Scale, g.Unsigned
			}
		}
	}
}

// integerHolds reports whether the observed numeric shape holds every value
// of the expected integer: a wider signed integer, an equal or wider
// unsigned one for an unsigned source, or a scale-zero decimal with enough
// digits.
func integerHolds(w, g comparisonColumn) bool {
	digits, ok := signedDigits[w.Bits]
	if w.Unsigned {
		digits, ok = unsignedDigits[w.Bits]
	}
	// Signed inputs need a negative range even when the target has
	// enough decimal digits to hold every positive value.
	if !ok || g.Unsigned && !w.Unsigned {
		return false
	}
	switch {
	case g.Bits > 0 && g.Unsigned:
		return g.Bits >= w.Bits
	case g.Bits > 0:
		return g.Bits > w.Bits
	default:
		return g.Scale == 0 && g.Precision >= digits
	}
}

// pairedTyped parses the paired typed declaration "kind(length,timeScale)".
var pairedTyped = regexp.MustCompile(`^([A-Za-z]+)\((-?[0-9]+),([0-9]+)\)$`)

// textHolds reports whether an observed text domain holds every value of
// the expected bounded one: unbounded, or at least as long, with the same
// kind and scale. Other typed kinds must match exactly.
//
// Comparing lengths across engines is sound only because bounded text pairs
// must be neutral (typedPairAllowed refuses other bounded text): neutral
// values are ASCII, so byte and character lengths agree.
func textHolds(want, got string) bool {
	w, g := pairedTyped.FindStringSubmatch(want), pairedTyped.FindStringSubmatch(got)
	if w == nil || g == nil || w[1] != fmt.Sprint(Text) || g[1] != w[1] || w[3] != g[3] {
		return false
	}
	wl, err1 := strconv.Atoi(w[2])
	gl, err2 := strconv.Atoi(g[2])
	if err1 != nil || err2 != nil || wl < 1 {
		return false
	}
	return gl == -1 || gl >= wl
}
