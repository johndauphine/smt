package migration

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// StatementSpan is a half-open byte interval in the original SQL string.
// Neither parsing nor rehearsal regenerates candidate bytes.
type StatementSpan struct {
	Start, End int
}

type ddlToken struct {
	text       string
	start, end int
	kind       byte
}

const (
	sqlWord      = 'w'
	sqlName      = 'i'
	sqlNumber    = 'n'
	sqlMark      = 'p'
	maxDDLTokens = 20000
	maxDDLDepth  = 12
)

func lexScratchDDL(engine, sql string) ([]ddlToken, error) {
	return lexDDL(engine, sql, false)
}

func lexDDL(engine, sql string, sourceFile bool) ([]ddlToken, error) {
	if len(sql) == 0 || len(sql) > maxScriptBytes || !utf8.ValidString(sql) {
		return nil, fmt.Errorf("candidate size or encoding is outside the supported subset")
	}
	var out []ddlToken
	for i := 0; i < len(sql); {
		start := i
		ch := sql[i]
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' {
			i++
			continue
		}
		// Skip standalone source-file line comments only between
		// statements. Keep them outside every executable span and leave
		// the candidate grammar unchanged. Block comments (including
		// MySQL executable comments) are never accepted.
		if sourceFile && (len(out) == 0 || out[len(out)-1].kind == sqlMark && out[len(out)-1].text == ";") && strings.HasPrefix(sql[i:], "-- ") {
			for i < len(sql) && sql[i] != '\n' && sql[i] != '\r' {
				i++
			}
			continue
		}
		if len(out) == maxDDLTokens {
			return nil, fmt.Errorf("candidate token limit exceeded")
		}
		token := ddlToken{start: start}
		switch {
		case ddlLetter(ch):
			i++
			for i < len(sql) && (ddlLetter(sql[i]) || ddlDigit(sql[i])) {
				i++
			}
			token.kind, token.text = sqlWord, sql[start:i]
		case ddlDigit(ch) || ch == '-' && i+1 < len(sql) && ddlDigit(sql[i+1]):
			i++
			for i < len(sql) && (ddlDigit(sql[i]) || sql[i] == '.') {
				i++
			}
			if !validNumber(sql[start:i]) {
				return nil, fmt.Errorf("invalid numeric literal at byte %d", start)
			}
			token.kind, token.text = sqlNumber, sql[start:i]
		case ch == '"' && engine != "mysql", ch == '[' && engine == "mssql", ch == 96 && engine == "mysql":
			closeQuote := ch
			if ch == '[' {
				closeQuote = ']'
			}
			var ident strings.Builder
			i++
			for {
				if i >= len(sql) || sql[i] < ' ' || sql[i] == 127 || ident.Len() > 512 {
					return nil, fmt.Errorf("invalid quoted identifier at byte %d", start)
				}
				c := sql[i]
				i++
				if c == closeQuote {
					if i >= len(sql) || sql[i] != closeQuote {
						break
					}
					i++
				}
				ident.WriteByte(c)
			}
			if ident.Len() == 0 {
				return nil, fmt.Errorf("empty quoted identifier at byte %d", start)
			}
			token.kind, token.text = sqlName, ident.String()
		case strings.ContainsRune("(),;=<>.", rune(ch)):
			i++
			if i < len(sql) && ((ch == '<' || ch == '>') && sql[i] == '=' || ch == '<' && sql[i] == '>') {
				i++
			}
			token.kind, token.text = sqlMark, sql[start:i]
		default:
			return nil, fmt.Errorf("token outside the DDL subset at byte %d", start)
		}
		token.end = i
		out = append(out, token)
	}
	return out, nil
}

func ddlLetter(b byte) bool { return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b == '_' }
func ddlDigit(b byte) bool  { return b >= '0' && b <= '9' }

type parsedDDL struct {
	spans    []StatementSpan
	tables   map[string]*ddlTable
	createAt map[int]string // statement index -> physical table created
	order    []string       // dependencies first, for cleanup in reverse
}

type ddlTable struct {
	columns      map[string]bool
	objects      map[string]bool
	dependencies []string
}

type scratchParser struct {
	tokens     []ddlToken
	i          int
	engine     string
	catalog    Catalog
	names      NameMap
	result     parsedDDL
	sourceFile bool // discover local names only for the operator-supplied source
	// decl describes the last neutral text declaration columnType parsed.
	decl neutralDecl
}

// neutralDecl is what a neutral text declaration promises to store: rep
// ranks its character repertoire, bytes marks a bounded length counted in
// bytes rather than characters, and tier ranks the capacity of an unbounded
// declaration (0 for a bounded one).
type neutralDecl struct {
	rep   int
	bytes bool
	tier  int
}

// Character repertoire ranks, ordered by what a declaration can store.
// PostgreSQL UTF8, MySQL utf8mb4 and SQL Server NVARCHAR (which stores
// surrogate pairs under any collation) hold all of Unicode; MySQL utf8mb3
// holds the Basic Multilingual Plane only.
const (
	repUnknown = iota
	repASCII
	repSingleByte
	repBMP
	repUnicode
)

// mysqlRepertoire ranks a MySQL character set.
func mysqlRepertoire(charset string) int {
	switch charset {
	case "ascii":
		return repASCII
	case "latin1":
		return repSingleByte
	case "utf8mb3", "utf8":
		return repBMP
	case "utf8mb4":
		return repUnicode
	}
	return repUnknown
}

// Unbounded text capacity tiers, ordered: MySQL TEXT and MEDIUMTEXT hold
// less than LONGTEXT, SQL Server MAX and PostgreSQL text.
const (
	tierBounded = iota
	tierText
	tierMedium
	tierMax
)

// ParseScratchDDL recognizes the complete positive DDL subset. A caller
// cannot select individual spans or skip surrounding text for validation.
func ParseScratchDDL(req ValidationRequest) ([]StatementSpan, error) {
	parsed, err := parseScratchDDL(req)
	return parsed.spans, err
}

func parseScratchDDL(req ValidationRequest) (parsedDDL, error) {
	profile := req.Names.Profile
	if !validCatalog(req.Catalog, req.Catalog.Engine) || profile.Namespace != "" || dialectFor(profile.Engine) == nil ||
		!typedPairAllowed(req.Catalog, profile.Engine) {
		return parsedDDL{}, fmt.Errorf("invalid catalog or unqualified name map")
	}
	expected, err := FreezeNames(req.Catalog, profile, req.Names.Names)
	if err != nil || jsonDigest(expected) != jsonDigest(req.Names) {
		return parsedDDL{}, fmt.Errorf("invalid frozen physical bindings")
	}
	tokens, err := lexScratchDDL(profile.Engine, req.Script)
	if err != nil {
		return parsedDDL{}, err
	}
	p := scratchParser{tokens: tokens, engine: profile.Engine, catalog: req.Catalog, names: req.Names,
		result: parsedDDL{tables: make(map[string]*ddlTable), createAt: make(map[int]string)}}
	if err := p.parseStatements(); err != nil {
		return parsedDDL{}, err
	}
	if len(p.result.tables) != len(req.Catalog.Tables) {
		return parsedDDL{}, fmt.Errorf("candidate is missing required tables")
	}
	var tableNames []string
	typedPostgres := profile.Engine == "postgres" && hasTypedColumns(req.Catalog)
	for _, table := range req.Catalog.Tables {
		name, _ := req.Names.lookup("table", table.Name, table.Name)
		if typedPostgres && slices.Contains(postgresTypeNames, name) {
			return parsedDDL{}, fmt.Errorf("candidate table name can shadow an allowlisted type")
		}
		tableNames = append(tableNames, name)
		created := p.result.tables[name]
		if created == nil || len(created.columns) != len(table.Columns) {
			return parsedDDL{}, fmt.Errorf("candidate is missing required columns")
		}
	}
	order, err := dependencyOrder(tableNames, func(name string) []string { return p.result.tables[name].dependencies })
	if err != nil {
		return parsedDDL{}, err
	}
	p.result.order = order
	return p.result, nil
}

func (p *scratchParser) parseStatements() error {
	for p.i < len(p.tokens) {
		start := p.tokens[p.i].start
		if len(p.result.spans) >= 1024 {
			return fmt.Errorf("candidate statement limit exceeded")
		}
		if err := p.statement(); err != nil {
			return err
		}
		if !p.take(";") && p.i < len(p.tokens) {
			return p.invalid("expected statement terminator")
		}
		p.result.spans = append(p.result.spans, StatementSpan{start, p.tokens[p.i-1].end})
	}
	return nil
}

func dependencyOrder(names []string, dependencies func(string) []string) ([]string, error) {
	remaining := slices.Clone(names)
	order := make([]string, 0, len(names))
	for len(remaining) > 0 {
		next := slices.IndexFunc(remaining, func(n string) bool {
			return !slices.ContainsFunc(dependencies(n), func(dep string) bool {
				return n != dep && !slices.Contains(order, dep)
			})
		})
		if next < 0 {
			return nil, fmt.Errorf("cyclic or missing foreign dependency")
		}
		order = append(order, remaining[next])
		remaining = slices.Delete(remaining, next, next+1)
	}
	return order, nil
}

// Only parser-owned descriptions and positions, never a driver message or
// arbitrary identifier, can be used as a model diagnostic.
type syntaxFinding struct {
	statement, offset int
	reason            string
}

func (s *syntaxFinding) Error() string {
	return fmt.Sprintf("statement %d, %s at byte %d", s.statement, s.reason, s.offset)
}

func (p *scratchParser) invalid(reason string) error {
	at := 0
	if p.i < len(p.tokens) {
		at = p.tokens[p.i].start
	} else if len(p.tokens) > 0 {
		at = p.tokens[len(p.tokens)-1].end
	}
	return &syntaxFinding{len(p.result.spans) + 1, at, reason}
}

func (p *scratchParser) take(word string) bool {
	if p.i < len(p.tokens) {
		t := p.tokens[p.i]
		if (t.kind == sqlWord || t.kind == sqlMark) && strings.EqualFold(t.text, word) {
			p.i++
			return true
		}
	}
	return false
}

func (p *scratchParser) expect(words ...string) error {
	for _, word := range words {
		if !p.take(word) {
			return p.invalid("expected " + word)
		}
	}
	return nil
}

func (p *scratchParser) identifier() (string, error) {
	if p.i == len(p.tokens) || (p.tokens[p.i].kind != sqlWord && p.tokens[p.i].kind != sqlName) {
		return "", p.invalid("expected a local identifier")
	}
	t := p.tokens[p.i]
	p.i++
	if p.sourceFile && !sourceIdentifier(t.text) {
		return "", p.invalid("source requires a simple unqualified identifier")
	}
	if t.kind == sqlWord && p.engine == "postgres" {
		return strings.ToLower(t.text), nil
	}
	return t.text, nil
}

func (p *scratchParser) number(integer bool) (string, error) {
	if p.i == len(p.tokens) || p.tokens[p.i].kind != sqlNumber || (integer && !validInteger(p.tokens[p.i].text)) {
		return "", p.invalid("expected a bounded numeric literal")
	}
	t := p.tokens[p.i].text
	p.i++
	return t, nil
}

func (p *scratchParser) tableName() (physical, logical string, err error) {
	physical, err = p.identifier()
	if err != nil {
		return "", "", err
	}
	if p.sourceFile {
		return physical, physical, nil
	}
	for _, n := range p.names.Names {
		if n.Kind == "table" && n.Physical == physical {
			return physical, n.Logical, nil
		}
	}
	return "", "", p.invalid("table is outside the frozen name map")
}

func (p *scratchParser) bound(kind, table string) (string, error) {
	name, err := p.identifier()
	if err != nil {
		return "", err
	}
	if p.sourceFile {
		return name, nil
	}
	for _, n := range p.names.Names {
		if n.Kind == kind && n.Table == table && n.Physical == name {
			return name, nil
		}
	}
	return "", &syntaxFinding{len(p.result.spans) + 1, p.tokens[p.i-1].start, kind + " is outside the frozen physical name map"}
}

func (p *scratchParser) statement() error {
	switch {
	case p.take("CREATE"):
		if p.take("TABLE") {
			return p.createTable()
		}
		p.take("UNIQUE")
		p.sqlServerKeyStorage()
		if err := p.expect("INDEX"); err != nil {
			return p.invalid("only CREATE TABLE or scoped CREATE INDEX is supported")
		}
		return p.index()
	case p.take("ALTER"):
		if err := p.expect("TABLE"); err != nil {
			return err
		}
		physical, logical, err := p.tableName()
		if err != nil {
			return err
		}
		t := p.result.tables[physical]
		if t == nil {
			return p.invalid("constraint owner has not been created")
		}
		if err := p.expect("ADD", "CONSTRAINT"); err != nil {
			return err
		}
		return p.constraint(t, logical)
	default:
		return p.invalid("statement outside the DDL subset")
	}
}

func (p *scratchParser) createTable() error {
	physical, logical, err := p.tableName()
	if err != nil {
		return err
	}
	if p.result.tables[physical] != nil {
		return p.invalid("duplicate table")
	}
	t := &ddlTable{columns: make(map[string]bool), objects: make(map[string]bool)}
	p.result.tables[physical] = t
	p.result.createAt[len(p.result.spans)] = physical
	if err := p.expect("("); err != nil {
		return err
	}
	for {
		switch {
		case p.take("CONSTRAINT"):
			err = p.constraint(t, logical)
		case p.engine == "mysql" && (p.take("INDEX") || p.take("KEY")):
			err = p.inlineIndex(t, logical)
		case p.sourceFile && p.i < len(p.tokens) && p.tokens[p.i].kind == sqlWord && slices.Contains([]string{"PRIMARY", "UNIQUE", "CHECK", "FOREIGN"}, strings.ToUpper(p.tokens[p.i].text)):
			err = p.constraintBody(t, logical)
		default:
			err = p.column(t, logical)
		}
		if err != nil {
			return err
		}
		if !p.take(",") {
			break
		}
	}
	return p.expect(")")
}

func (p *scratchParser) column(t *ddlTable, table string) error {
	name, err := p.bound("column", table)
	if err != nil {
		return err
	}
	if t.columns[name] {
		return p.invalid("duplicate column")
	}
	t.columns[name] = true
	kind, err := p.columnType()
	if err != nil {
		return err
	}
	logical := ""
	for _, b := range p.names.Names {
		if b.Kind == "column" && b.Table == table && b.Physical == name {
			logical = b.Logical
			break
		}
	}
	facts, _ := p.catalog.table(table)
	col, _ := columnFact(facts, logical)
	shape, typed := columnTypedShape(p.catalog.Engine, col)
	if p.sourceFile {
		typed = !numericType(kind)
	} else if typed && kind != string(shape.kind) && !(kind == neutralTextKind && shape.neutral) || !typed && !numericType(kind) {
		return p.invalid("candidate column domain differs from the frozen action domain")
	} else if kind == neutralTextKind && !neutralDeclFits(p.catalog.Engine, col, shape, p.decl) {
		return p.invalid("neutral text declaration narrows the source repertoire or capacity")
	}
	seen := make(map[string]bool)
	identityAllowed := kind == "bigint" || kind == "int" || kind == "integer" || kind == "smallint"
	for {
		var clause string
		switch {
		case p.sourceFile && p.take("PRIMARY"):
			clause, err = "primary", p.expect("KEY")
		case p.sourceFile && p.take("UNIQUE"):
			clause = "unique"
		case p.sourceFile && p.engine != "mysql" && p.take("REFERENCES"):
			clause, err = "reference", p.referencedKey(t, 1)
		case p.take("NOT"):
			clause, err = "null", p.expect("NULL")
		case p.take("NULL"):
			clause = "null"
		case p.take("DEFAULT"):
			if typed {
				return p.invalid("typed defaults require a separate expression adapter")
			}
			clause = "default"
			_, err = p.numericOperand(0)
		case p.engine == "mssql" && p.take("IDENTITY"):
			clause = "identity"
			if err = p.expect("("); err == nil {
				_, err = p.number(true)
			}
			if err == nil {
				err = p.expect(",")
			}
			if err == nil {
				err = p.nonzeroNumber()
			}
			if err == nil {
				err = p.expect(")")
			}
		case p.engine == "postgres" && p.take("GENERATED"):
			clause, err = "identity", p.pgIdentity()
		case p.engine == "mysql" && p.take("AUTO_INCREMENT"):
			clause, err = "identity", p.invalid("MySQL identity needs a separately verified declared seed and session increment")
		default:
			if seen["identity"] && (seen["default"] || !identityAllowed) {
				return p.invalid("incompatible identity declaration")
			}
			return nil
		}
		if err != nil {
			return err
		}
		if seen[clause] {
			return p.invalid("duplicate column clause")
		}
		seen[clause] = true
	}
}

func (p *scratchParser) columnType() (string, error) {
	if p.i == len(p.tokens) || p.tokens[p.i].kind != sqlWord {
		return "", p.invalid("expected an allowlisted column type")
	}
	kind := strings.ToLower(p.tokens[p.i].text)
	p.i++
	p.decl = neutralDecl{}
	if p.engine == "postgres" {
		p.decl.rep = repUnicode
	}
	switch kind {
	case "smallint", "int", "integer", "bigint":
	case "boolean", "bit":
		// PostgreSQL boolean, SQL Server bit and MySQL BOOLEAN (an alias
		// of tinyint(1)) hold the boolean domain.
		if kind == "bit" && p.engine != "mssql" || kind == "boolean" && p.engine == "mssql" {
			return "", p.invalid("unsupported boolean declaration")
		}
		return string(Boolean), nil
	case "tinyint", "mediumint":
		if p.engine == "postgres" || kind == "mediumint" && p.engine == "mssql" {
			return "", p.invalid("numeric type is unsupported for this engine")
		}
		// MySQL tinyint(1) is the boolean convention; a signed one is the
		// boolean domain (see booleanColumn).
		if p.engine == "mysql" && kind == "tinyint" {
			save := p.i
			if p.take("(") && p.i < len(p.tokens) && p.tokens[p.i].kind == sqlNumber && p.tokens[p.i].text == "1" {
				p.i++
				if err := p.expect(")"); err != nil {
					return "", err
				}
				if p.i < len(p.tokens) && strings.EqualFold(p.tokens[p.i].text, "UNSIGNED") {
					return "", p.invalid("an unsigned tinyint(1) is outside the boolean domain")
				}
				return string(Boolean), nil
			}
			p.i = save
		}
	case "numeric", "decimal":
		if err := p.expect("("); err != nil {
			return "", err
		}
		prec, err := p.number(true)
		if err != nil {
			return "", err
		}
		if err := p.expect(","); err != nil {
			return "", err
		}
		scale, err := p.number(true)
		if err != nil {
			return "", err
		}
		n, ne := strconv.Atoi(prec)
		s, se := strconv.Atoi(scale)
		if ne != nil || se != nil || n < 1 || n > 38 || s < 0 || s > n || p.engine == "mysql" && s > 30 {
			return "", p.invalid("precision or scale is outside the shared numeric subset")
		}
		if err := p.expect(")"); err != nil {
			return "", err
		}
	case "nvarchar", "varbinary":
		if p.engine != "mssql" {
			return "", p.invalid("expected SQL Server large-value column")
		}
		if kind == "varbinary" {
			return string(Bytes), p.expect("(", "MAX", ")")
		}
		return p.mssqlText(kind)
	case "longtext", "longblob":
		if p.engine != "mysql" {
			return "", p.invalid("expected MySQL large-value column")
		}
		if kind == "longblob" {
			return string(Bytes), nil
		}
		// The pinned binary form is large text; any other is neutral text.
		save := p.i
		if p.expect("CHARACTER", "SET", "utf8mb4", "COLLATE", mysqlTextCollation) == nil {
			return string(Text), nil
		}
		p.i = save
		p.decl.tier = tierMax
		return neutralTextKind, p.neutralCollation()
	case "tinytext", "mediumtext":
		if p.engine != "mysql" {
			return "", p.invalid("expected a MySQL text tier")
		}
		if kind == "mediumtext" {
			p.decl.tier = tierMedium
		} else {
			// TINYTEXT holds 255 bytes, not characters.
			p.decl.bytes = true
		}
		return neutralTextKind, p.neutralCollation()
	case "datetimeoffset":
		if p.engine != "mssql" {
			return "", p.invalid("unsupported offset timestamp declaration")
		}
		if p.i == len(p.tokens) || p.tokens[p.i].text != "(" {
			return "", p.invalid("explicit fractional precision required")
		}
		return string(OffsetTimestamp), p.optionalTypeLength(0, 6)
	case "timestamptz":
		if p.engine != "postgres" {
			return "", p.invalid("unsupported offset timestamp declaration")
		}
		return string(OffsetTimestamp), p.optionalTypeLength(0, 6)
	case "datetime", "datetime2":
		if kind == "datetime" && p.engine != "mysql" || kind == "datetime2" && p.engine != "mssql" {
			return "", p.invalid("unsupported local timestamp declaration")
		}
		if p.i == len(p.tokens) || p.tokens[p.i].text != "(" {
			return "", p.invalid("explicit fractional precision required")
		}
		return string(LocalTimestamp), p.optionalTypeLength(0, 6)
	case "text", "varchar", "character":
		switch {
		case p.engine == "mssql" && kind == "varchar":
			return p.mssqlText(kind)
		case p.engine == "mysql" && kind == "varchar":
			if err := p.requiredTypeLength(1, maxNeutralLength); err != nil {
				return "", err
			}
			return neutralTextKind, p.neutralCollation()
		case p.engine == "mysql" && kind == "text":
			p.decl.tier = tierText
			return neutralTextKind, p.neutralCollation()
		case p.engine != "postgres":
			return "", p.invalid("typed text requires the PostgreSQL adapter")
		}
		if kind == "character" {
			if err := p.expect("VARYING"); err != nil {
				return "", err
			}
		}
		if kind != "text" {
			if err := p.optionalTypeLength(1, maxTypedValueBytes); err != nil {
				return "", err
			}
		}
		// The pinned pg_catalog C collation is the binary text shape. Any
		// other collation, or none, declares neutral text.
		save := p.i
		if p.take("COLLATE") && p.take("pg_catalog") && p.take(".") {
			if collation, err := p.identifier(); err == nil && collation == "C" {
				if kind != "text" && !p.sourceFile && p.catalog.Engine != "postgres" {
					// Bounded C-collated text from another engine can only
					// hold a neutral source column; C compares bytewise.
					return neutralTextKind, nil
				}
				return string(Text), nil
			}
		}
		p.i = save
		if kind == "text" {
			p.decl.tier = tierMax
		}
		return neutralTextKind, p.neutralCollation()
	case "date":
		return string(Date), nil
	case "bytea", "time", "timestamp":
		if p.engine != "postgres" {
			return "", p.invalid("typed binary or temporal column requires the PostgreSQL adapter")
		}
		switch kind {
		case "bytea":
			return string(Bytes), nil
		}
		if err := p.optionalTypeLength(0, 6); err != nil {
			return "", err
		}
		if p.take("WITHOUT") {
			if err := p.expect("TIME", "ZONE"); err != nil {
				return "", err
			}
		} else if kind == "timestamp" && p.take("WITH") {
			if err := p.expect("TIME", "ZONE"); err != nil {
				return "", err
			}
			return string(OffsetTimestamp), nil
		}
		if kind == "time" {
			return string(Time), nil
		}
		return string(LocalTimestamp), nil
	default:
		return "", p.invalid("unrecognized column type")
	}
	if p.engine == "mysql" {
		p.take("UNSIGNED")
	}
	return kind, nil
}

// neutralTextKind is the column kind of a text declaration outside the
// pinned binary forms. It is accepted only for a neutral text column, whose
// values do not depend on collation (see neutralText).
const neutralTextKind = "neutral_text"

// mssqlText parses a SQL Server NVARCHAR or VARCHAR after its keyword. Only
// NVARCHAR(MAX) COLLATE Latin1_General_100_BIN2 is the binary text shape;
// any other length or collation declares neutral text.
func (p *scratchParser) mssqlText(kind string) (string, error) {
	if err := p.expect("("); err != nil {
		return "", err
	}
	unbounded := p.take("MAX")
	if !unbounded {
		value, err := p.number(true)
		if n, convErr := strconv.Atoi(value); err != nil || convErr != nil || n < 1 || n > maxNeutralLength {
			return "", p.invalid("column length is outside the neutral text subset")
		}
	}
	if err := p.expect(")"); err != nil {
		return "", err
	}
	p.decl.rep = repSingleByte
	if kind == "nvarchar" {
		p.decl.rep = repUnicode
	}
	if unbounded {
		p.decl.tier = tierMax
	}
	if unbounded && kind == "nvarchar" {
		save := p.i
		if p.take("COLLATE") && p.take(sqlServerTextCollation) {
			return string(Text), nil
		}
		p.i = save
	}
	return neutralTextKind, p.neutralCollation()
}

// neutralCharsets are the MySQL character sets whose default collations are
// on the neutral allowlist.
var neutralCharsets = map[string]bool{"utf8mb4": true, "utf8mb3": true, "utf8": true, "latin1": true, "ascii": true}

// neutralCollation consumes an optional MySQL CHARACTER SET and an optional
// COLLATE clause, schema-qualified on PostgreSQL. SQL Server and MySQL names
// must be on the neutral allowlist (see neutralCollationAllowed), because a
// language tailoring can merge neutral values. PostgreSQL names are not
// checked: a candidate cannot create a collation, and the predefined ones
// are deterministic. An omitted collation takes the scratch database
// default; the target read-back types the column only under an allowlisted
// collation, so any other default fails the comparison.
func (p *scratchParser) neutralCollation() error {
	name := func() (string, error) {
		if p.i == len(p.tokens) || p.tokens[p.i].kind != sqlWord && p.tokens[p.i].kind != sqlName {
			return "", p.invalid("expected a collation or character set name")
		}
		p.i++
		return p.tokens[p.i-1].text, nil
	}
	if p.engine == "mysql" && p.take("CHARACTER") {
		if err := p.expect("SET"); err != nil {
			return err
		}
		charset, err := name()
		if err != nil {
			return err
		}
		if !neutralCharsets[strings.ToLower(charset)] {
			return p.invalid("character set is outside the neutral text subset")
		}
		p.decl.rep = mysqlRepertoire(strings.ToLower(charset))
	}
	if !p.take("COLLATE") {
		return nil
	}
	collation, err := name()
	if err != nil {
		return err
	}
	switch p.engine {
	case "postgres":
		if p.take(".") {
			_, err = name()
		}
		return err
	case "mysql":
		collation = strings.ToLower(collation)
		charset, _, _ := strings.Cut(collation, "_")
		p.decl.rep = mysqlRepertoire(charset)
	case "mssql":
		if p.decl.rep == repSingleByte && strings.Contains(strings.ToUpper(collation), "_UTF8") {
			// A UTF-8 VARCHAR(n) holds all of Unicode in n bytes.
			p.decl.rep, p.decl.bytes = repUnicode, p.decl.tier == tierBounded
		}
	}
	if !neutralCollationAllowed(p.engine, collation) {
		return p.invalid("collation is outside the neutral text subset")
	}
	return nil
}

// neutralDeclFits reports whether a candidate's neutral declaration keeps
// the source column's repertoire and, when unbounded, its capacity tier.
// The scratch comparison measures neutral values only, which fit any
// repertoire, so a candidate that could not store the source's other
// characters or long values would otherwise pass as verified.
func neutralDeclFits(engine string, col ColumnFact, shape typedShape, decl neutralDecl) bool {
	rep, bytes := neutralSourceRepertoire(engine, col)
	if decl.rep < rep {
		return false
	}
	// A length in bytes holds as many characters as the source only when
	// the source is ASCII or counts its own length in bytes. A single-byte
	// latin1 or code page 1252 character can take two bytes in UTF-8.
	if decl.bytes && rep > repASCII && !bytes {
		return false
	}
	if shape.length >= 0 {
		return decl.tier == tierBounded
	}
	return decl.tier >= neutralSourceTier(engine, col)
}

// requiredTypeLength parses a mandatory (n) with n in [minimum, maximum].
func (p *scratchParser) requiredTypeLength(minimum, maximum int) error {
	if p.i == len(p.tokens) || p.tokens[p.i].text != "(" {
		return p.invalid("explicit column length required")
	}
	return p.optionalTypeLength(minimum, maximum)
}

func (p *scratchParser) nonzeroNumber() error {
	n, err := p.number(true)
	if err == nil && canonicalNumber(n) == "0" {
		return p.invalid("identity increment must be nonzero")
	}
	return err
}

func (p *scratchParser) pgIdentity() error {
	if !p.take("ALWAYS") {
		if err := p.expect("BY", "DEFAULT"); err != nil {
			return err
		}
	}
	if err := p.expect("AS", "IDENTITY"); err != nil || !p.take("(") {
		return err
	}
	seen := make(map[string]bool)
	for !p.take(")") {
		var key string
		var err error
		switch {
		case p.take("START"):
			key, err = "start", p.expect("WITH")
		case p.take("INCREMENT"):
			key = "increment"
			p.take("BY")
		case p.take("MINVALUE"):
			key = "min"
		case p.take("MAXVALUE"):
			key = "max"
		case p.take("CACHE"):
			key = "cache"
		default:
			return p.invalid("unsupported identity option")
		}
		if err != nil || seen[key] {
			return p.invalid("invalid or repeated identity option")
		}
		seen[key] = true
		if key == "increment" {
			err = p.nonzeroNumber()
		} else {
			_, err = p.number(true)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *scratchParser) numericOperand(depth int) (string, error) {
	if depth >= maxDDLDepth {
		return "", p.invalid("expression depth exceeded")
	}
	if p.take("(") {
		value, err := p.numericOperand(depth + 1)
		if err != nil {
			return "", err
		}
		return value, p.expect(")")
	}
	if p.take("NULL") {
		return "null", nil
	}
	n, err := p.number(false)
	return canonicalNumber(n), err
}

func (p *scratchParser) constraint(t *ddlTable, table string) error {
	name, err := p.bound("constraint", table)
	if err != nil {
		return err
	}
	if t.objects[name] {
		return p.invalid("duplicate constraint")
	}
	t.objects[name] = true
	return p.constraintBody(t, table)
}

func (p *scratchParser) constraintBody(t *ddlTable, table string) error {
	var err error
	switch {
	case p.take("PRIMARY"):
		if err := p.expect("KEY"); err != nil {
			return err
		}
		p.sqlServerKeyStorage()
		_, err = p.columnList(table, p.engine != "postgres")
	case p.take("UNIQUE"):
		p.sqlServerKeyStorage()
		_, err = p.columnList(table, p.engine != "postgres")
	case p.take("FOREIGN"):
		err = p.foreign(t, table)
	case p.take("CHECK"):
		if err = p.expect("("); err == nil {
			var columns []string
			if p.sourceFile {
				for column := range t.columns {
					columns = append(columns, column)
				}
			}
			for _, binding := range p.names.Names {
				if binding.Kind == "column" && binding.Table == table {
					columns = append(columns, binding.Physical)
				}
			}
			_, err = p.readCheckTerms(columns, 0)
		}
		if err == nil {
			err = p.expect(")")
		}
	default:
		err = p.invalid("unsupported constraint")
	}
	return err
}

func (p *scratchParser) foreign(t *ddlTable, table string) error {
	if err := p.expect("KEY"); err != nil {
		return err
	}
	left, err := p.columnList(table, false)
	if err != nil {
		return err
	}
	if err := p.expect("REFERENCES"); err != nil {
		return err
	}
	return p.referencedKey(t, left)
}

func (p *scratchParser) referencedKey(t *ddlTable, left int) error {
	physical, logical, err := p.tableName()
	if err != nil || p.result.tables[physical] == nil {
		return p.invalid("referenced table has not been created")
	}
	right, err := p.columnList(logical, false)
	if err != nil || left != right {
		return p.invalid("foreign key arity is invalid")
	}
	t.dependencies = append(t.dependencies, physical)
	seen := make(map[string]bool)
	for p.take("ON") {
		action := "update"
		if p.take("DELETE") {
			action = "delete"
		} else if err := p.expect("UPDATE"); err != nil {
			return err
		}
		if seen[action] {
			return p.invalid("repeated referential action")
		}
		seen[action] = true
		switch {
		case p.take("CASCADE"):
		case p.take("RESTRICT") && p.engine != "mssql":
		case p.take("NO"):
			err = p.expect("ACTION")
		case p.take("SET"):
			if !p.take("NULL") {
				if p.engine == "mysql" {
					return p.invalid("unsupported MySQL referential action")
				}
				err = p.expect("DEFAULT")
			}
		default:
			err = p.invalid("unsupported referential action")
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *scratchParser) columnList(table string, directions bool) (int, error) {
	if err := p.expect("("); err != nil {
		return 0, err
	}
	seen := make(map[string]bool)
	for {
		col, err := p.bound("column", table)
		if err != nil || seen[col] || p.sourceFile && !p.result.tables[table].columns[col] {
			return 0, p.invalid("duplicate or unbound key column")
		}
		seen[col] = true
		if directions && !p.take("ASC") {
			p.take("DESC")
		}
		if !p.take(",") {
			break
		}
	}
	return len(seen), p.expect(")")
}

func (p *scratchParser) sqlServerKeyStorage() {
	if p.engine == "mssql" && !p.take("CLUSTERED") {
		p.take("NONCLUSTERED")
	}
}

// On MySQL the index must be part of the initial CREATE TABLE so
// the InnoDB object ID stays stable throughout the lease. An implicit
// foreign key index may share the constraint name.
func (p *scratchParser) inlineIndex(t *ddlTable, table string) error {
	name, err := p.bound("index", table)
	if err != nil {
		return err
	}
	key := "index\x00" + name
	if t.objects[key] {
		return p.invalid("duplicate inline index")
	}
	t.objects[key] = true
	_, err = p.columnList(table, true)
	return err
}

func (p *scratchParser) index() error {
	name, err := p.identifier()
	if err != nil {
		return err
	}
	if err := p.expect("ON"); err != nil {
		return err
	}
	physical, logical, err := p.tableName()
	if err != nil {
		return err
	}
	t := p.result.tables[physical]
	if t == nil || t.objects[name] {
		return p.invalid("duplicate index or uncreated table")
	}
	if !p.sourceFile && !slices.ContainsFunc(p.names.Names, func(n NameBinding) bool {
		return n.Kind == "index" && n.Table == logical && n.Physical == name
	}) {
		return p.invalid("index is outside the frozen name map")
	}
	t.objects[name] = true
	_, err = p.columnList(logical, true)
	return err
}

func (p *scratchParser) optionalTypeLength(minimum, maximum int) error {
	if !p.take("(") {
		return nil
	}
	value, err := p.number(true)
	if err != nil {
		return err
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < minimum || n > maximum {
		return p.invalid("column length or precision is outside the typed subset")
	}
	return p.expect(")")
}
