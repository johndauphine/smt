//go:build smt_scratch_integration

package migration

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// This grammar is specific to the checked-in CRM fixtures. It is deliberately
// outside the CLI, the public API and the ordinary migration DDL parser.
type crmTable struct {
	name    string
	columns []string
}
type crmIndex struct{ name, table, col string }
type crmSpec struct {
	indexes []crmIndex
	tables  []crmTable
	names   map[string]bool
	source  parsedDDL
}

var (
	crmIndexKey = regexp.MustCompile(`(?m)^    KEY (idx_[a-z_]+) +\(([a-z_]+)\),`)
	crmHeader   = regexp.MustCompile("(?m)^CREATE TABLE ([A-Za-z0-9_]+) [(]")
	crmField    = regexp.MustCompile(`(?m)^    ([a-z][a-z0-9_]*)[ \t]+[A-Z]`)
	crmObject   = regexp.MustCompile("(?i)(?:CONSTRAINT|UNIQUE KEY|KEY) +([a-z][a-z0-9_]*)")
)

// Only the pinned source files use this layout. A candidate always goes
// through the complete token grammar below, including statement boundaries.
func crmSource(t *testing.T, engine string) (string, crmSpec) {
	t.Helper()
	src := fullCRMFixture(t, engine)
	spec := crmSpec{names: map[string]bool{}}
	spec.source.createAt = map[int]string{}
	headers := crmHeader.FindAllStringSubmatchIndex(src, -1)
	if len(headers) != 15 {
		t.Fatal("expected 15 native tables")
	}
	count := 0
	for i, h := range headers {
		end := len(src)
		if i+1 < len(headers) {
			end = headers[i+1][0]
		}
		span := src[h[0]:end]
		last := strings.LastIndex(span, ";")
		if last < 0 {
			t.Fatal("missing native statement")
		}
		span = span[:last+1]
		tbl := crmTable{name: src[h[2]:h[3]]}
		for _, m := range crmField.FindAllStringSubmatch(span, -1) {
			tbl.columns = append(tbl.columns, m[1])
		}
		for _, m := range crmIndexKey.FindAllStringSubmatch(span, -1) {
			spec.indexes = append(spec.indexes, crmIndex{m[1], tbl.name, m[2]})
		}
		for _, m := range crmObject.FindAllStringSubmatch(span, -1) {
			spec.names[strings.ToLower(m[1])] = true
		}
		spec.source.spans = append(spec.source.spans, StatementSpan{h[0], h[0] + len(span)})
		spec.source.createAt[i] = tbl.name
		spec.source.order = append(spec.source.order, tbl.name)
		spec.tables = append(spec.tables, tbl)
		count += len(tbl.columns)
	}
	if engine == "mysql" && len(spec.indexes) != 15 {
		t.Fatal("missing fixture indexes")
	}
	if count != map[string]int{"postgres": 172, "mysql": 177, "mssql": 176}[engine] {
		t.Fatalf("source column count %d", count)
	}
	return src, spec
}

const crmString byte = 's'

func crmLex(engine, s string) ([]ddlToken, error) {
	if len(s) == 0 || len(s) > maxScriptBytes || fullDialect[engine] == "" {
		return nil, fmt.Errorf("unsupported CRM script")
	}
	var tokens []ddlToken
	for i := 0; i < len(s); {
		start := i
		c := s[i]
		i++
		if c == ' ' || c == '\n' || c == '\t' || c == '\r' {
			continue
		}
		if len(tokens) >= maxDDLTokens {
			return nil, fmt.Errorf("too many tokens")
		}
		tok := ddlToken{start: start}
		switch {
		case ddlLetter(c):
			for i < len(s) && (ddlLetter(s[i]) || ddlDigit(s[i])) {
				i++
			}
			tok.kind = sqlWord
		case ddlDigit(c):
			for i < len(s) && (ddlDigit(s[i]) || s[i] == '.') {
				i++
			}
			if !validNumber(s[start:i]) {
				return nil, fmt.Errorf("invalid numeric literal at %d", start)
			}
			tok.kind = sqlNumber
		case c == 39:
			// No escapes or embedded quotes. A PostgreSQL regex may use a
			// backslash internally but never before its closing delimiter.
			for i < len(s) && s[i] != 39 {
				if s[i] < 32 || s[i] > 126 || s[i] == ';' || i-start > 256 ||
					s[i] == '\\' && (engine != "postgres" || i+1 >= len(s) || !strings.ContainsRune("s.", rune(s[i+1]))) {
					return nil, fmt.Errorf("unsupported literal at %d", start)
				}
				i++
			}
			if i >= len(s) || i+1 < len(s) && s[i+1] == 39 {
				return nil, fmt.Errorf("ambiguous literal at %d", start)
			}
			i++
			tok.kind = crmString
			tok.text = s[start:i]
		case c == '"' && engine == "postgres" || c == 91 && engine == "mssql" || c == 96 && engine == "mysql":
			closeQuote := c
			if c == 91 {
				closeQuote = 93
			}
			for i < len(s) && (ddlLetter(s[i]) || ddlDigit(s[i])) {
				i++
			}
			if i == start+1 || i >= len(s) || s[i] != closeQuote || i-start > 64 || i+1 < len(s) && s[i+1] == closeQuote {
				return nil, fmt.Errorf("invalid identifier at %d", start)
			}
			tok.kind = sqlName
			tok.text = s[start+1 : i]
			i++
		case engine == "postgres" && (strings.HasPrefix(s[start:], "::") || strings.HasPrefix(s[start:], "||") || strings.HasPrefix(s[start:], "[]")):
			i++
			tok.kind = sqlMark
		case engine == "postgres" && strings.HasPrefix(s[start:], "<@"):
			i++
			tok.kind = sqlMark
		case engine == "postgres" && (c == 91 || c == 93):
			tok.kind = sqlMark
		case strings.ContainsRune("(),;=<>+-*/~", rune(c)):
			if i < len(s) && (c == '-' && s[i] == '-' || c == '/' && s[i] == '*' || c == '*' && s[i] == '/') {
				return nil, fmt.Errorf("comment boundary at %d", start)
			}
			if i < len(s) && ((c == '<' || c == '>') && s[i] == '=' || c == '<' && s[i] == '>') {
				i++
			}
			tok.kind = sqlMark
		default:
			return nil, fmt.Errorf("unexpected token at byte %d", start)
		}
		if tok.text == "" {
			tok.text = strings.ToLower(s[start:i])
		}
		tok.end = i
		tokens = append(tokens, tok)
	}
	return tokens, nil
}

type crmParser struct {
	engine, script string
	spec           crmSpec
	table          crmTable
	ti, i, depth   int
	toks           []ddlToken
	objects        map[string]bool
}
type crmSyntax string

func (p *crmParser) fail(reason string) {
	pos := -1
	if p.i < len(p.toks) {
		pos = p.toks[p.i].start
	}
	panic(crmSyntax(fmt.Sprintf("table %d offset %d: %s", p.ti+1, pos, reason)))
}
func (p *crmParser) here() ddlToken {
	if p.i == len(p.toks) {
		return ddlToken{}
	}
	return p.toks[p.i]
}
func (p *crmParser) take(opts ...string) bool {
	t := p.here()
	if (t.kind == sqlWord || t.kind == sqlMark) && slices.Contains(opts, t.text) {
		p.i++
		return true
	}
	return false
}
func (p *crmParser) need(seq ...string) {
	for _, v := range seq {
		if !p.take(v) {
			p.fail("expected " + v)
		}
	}
}
func (p *crmParser) ident() string {
	t := p.here()
	if t.kind != sqlName && t.kind != sqlWord {
		p.fail("expected identifier")
	}
	p.i++
	// Only PostgreSQL folds bare identifiers. Keep the original spelling
	// for exact fixture bindings on case-sensitive SQL Server and MySQL.
	if t.kind == sqlWord && p.engine != "postgres" {
		return p.script[t.start:t.end]
	}
	return t.text
}
func (p *crmParser) number(max int) int {
	t := p.here()
	n, err := strconv.Atoi(t.text)
	if t.kind != sqlNumber || err != nil || n < 0 || n > max {
		p.fail("unsupported width or precision")
	}
	p.i++
	return n
}
func (p *crmParser) object() {
	n := strings.ToLower(p.ident())
	if !p.spec.names[n] && !crmDerivedName.MatchString(n) {
		p.fail("constraint name outside fixture")
	}
	if p.objects[n] {
		p.fail("duplicate constraint name")
	}
	p.objects[n] = true
}

var crmDerivedName = regexp.MustCompile("^(pk|fk|uq|ck|chk|df|uk|ix)_[a-z0-9_]{1,58}$")

func (p *crmParser) cols(t crmTable) {
	p.need("(")
	seen := map[string]bool{}
	for {
		col := p.ident()
		if !slices.Contains(t.columns, col) || seen[col] {
			p.fail("unknown or duplicate key column")
		}
		seen[col] = true
		if !p.take(",") {
			break
		}
	}
	p.need(")")
}
func (p *crmParser) references() {
	p.need("references")
	name := p.ident()
	for _, t := range p.spec.tables[:p.ti+1] {
		if name != strings.ToLower(t.name) {
			continue
		}
		p.cols(t)
		for p.take("on") {
			if !p.take("update", "delete") {
				p.fail("reference event")
			}
			switch {
			case p.take("cascade", "restrict"):
			case p.take("no"):
				p.need("action")
			case p.take("set"):
				p.need("null")
			default:
				p.fail("reference action")
			}
		}
		return
	}
	p.fail("unknown or forward reference")
}

func (p *crmParser) dataType() {
	start := p.i
	switch {
	case p.take("int", "integer", "smallint", "bigint", "date", "real"):
	case p.engine == "mssql" && p.take("bit", "money", "smallmoney", "uniqueidentifier", "image", "ntext", "smalldatetime", "datetime"):
	case p.engine == "mysql" && p.take("boolean", "mediumtext", "longtext", "tinytext", "json", "blob", "longblob", "mediumblob", "tinyblob", "double"):
	case p.engine != "postgres" && p.take("tinyint"):
		if p.take("(") {
			p.number(3)
			p.need(")")
		}
	case p.take("text", "float"):
		if p.take("(") {
			p.number(53)
			p.need(")")
		}
	case p.engine == "postgres" && p.take("boolean", "jsonb", "json", "bytea", "uuid"):
	case p.engine == "postgres" && p.take("double"):
		p.need("precision")
	case p.take("decimal", "numeric"):
		p.need("(")
		n := p.number(38)
		p.need(",")
		p.number(n)
		p.need(")")
	case p.take("time", "timestamp") || p.engine == "mssql" && p.take("datetime2", "datetimeoffset") || p.engine == "mysql" && p.take("datetime") || p.engine == "postgres" && p.take("timestamptz"):
		if p.take("(") {
			p.number(map[string]int{"postgres": 6, "mysql": 6, "mssql": 7}[p.engine])
			p.need(")")
		}
		if p.engine == "postgres" && p.take("without", "with") {
			p.need("time", "zone")
		}
	case p.take("varchar", "char") || p.engine == "mssql" && p.take("nvarchar", "nchar") || p.engine != "postgres" && p.take("varbinary", "binary"):
		p.need("(")
		if p.engine != "mssql" || !p.take("max") {
			p.number(8000)
		}
		p.need(")")
	case p.engine == "mysql" && p.take("enum", "set"):
		p.need("(")
		for {
			if p.here().kind != crmString {
				p.fail("enum literal")
			}
			p.i++
			if !p.take(",") {
				break
			}
		}
		p.need(")")
	default:
		p.fail("unsupported data type")
	}
	if p.engine == "postgres" && p.take("[]") {
		if p.i != start+2 || !slices.Contains([]string{"text", "bigint"}, p.toks[start].text) {
			p.fail("unsupported array element type")
		}
	}
	if p.engine == "mysql" {
		p.take("unsigned")
	}
}

// Only local arithmetic, fixed built-ins and predicates. No queries,
// function qualification, arbitrary casts or identifiers as executable text.
func (p *crmParser) expr() {
	p.depth++
	if p.depth > maxDDLDepth {
		p.fail("expression depth")
	}
	defer func() { p.depth-- }()
	p.atom()
	for {
		switch {
		case p.take("+", "-", "*", "/", "||", "=", "<>", "<", "<=", ">", ">=", "and", "or", "like", "between"):
			p.atom()
		case p.take("collate"):
			p.collation()
		case p.engine == "postgres" && p.take("<@"):
			p.atom()
		case p.take("is"):
			p.take("not")
			p.need("null")
		case p.here().text == "not" && p.i+1 < len(p.toks) && (p.toks[p.i+1].text == "like" || p.toks[p.i+1].text == "in"):
			p.need("not")
			if p.take("like") {
				p.atom()
			} else {
				p.need("in")
				p.args()
			}
		case p.take("in"):
			p.args()
		case p.take("regexp", "~"):
			p.pattern()
		case p.take("::"):
			p.dataType()
		case p.engine == "postgres" && p.take("at"):
			p.need("time", "zone")
			if !strings.EqualFold(p.here().text, "'utc'") {
				p.fail("only UTC supported")
			}
			p.i++
		default:
			return
		}
	}
}
func (p *crmParser) args() {
	p.need("(")
	for n := 0; ; n++ {
		if n >= 24 {
			p.fail("too many arguments")
		}
		p.expr()
		if !p.take(",") {
			break
		}
	}
	p.need(")")
}
func (p *crmParser) pattern() {
	tok := p.here()
	if tok.kind != crmString {
		p.fail("regular expression literal")
	}
	switch tok.text {
	case "'^#[0-9A-Fa-f]{6}$'", "'^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$'", "'^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$'":
		p.i++
	default:
		p.fail("unsupported regular expression")
	}
}
func (p *crmParser) atom() {
	t := p.here()
	switch {
	case p.take("-"):
		if p.here().kind != sqlNumber {
			p.fail("expected negative number")
		}
		p.i++
	case t.kind == sqlNumber || t.kind == crmString:
		p.i++
	case p.engine == "mssql" && p.take("n"):
		if p.here().kind != crmString {
			p.fail("expected Unicode literal")
		}
		p.i++
	case p.take("null", "true", "false"):
	case p.take("current_timestamp"):
		if p.take("(") {
			if !p.take(")") {
				p.number(6)
				p.need(")")
			}
		}
	case p.take("("):
		p.expr()
		p.need(")")
	case p.take("case"):
		p.need("when")
		p.expr()
		p.need("then")
		p.expr()
		if p.take("else") {
			p.expr()
		}
		p.need("end")
	case p.take("cast"):
		p.need("(")
		p.expr()
		p.need("as")
		if p.engine != "mysql" || !p.take("binary") {
			p.dataType()
		}
		p.need(")")
	case p.engine == "mysql" && p.take("binary"):
		changeCase := p.take("upper", "lower")
		if changeCase {
			p.need("(")
		}
		if !slices.Contains(p.table.columns, p.ident()) {
			p.fail("expected local column for binary comparison")
		}
		if changeCase {
			p.need(")")
		}
	case p.take("upper", "lower", "concat", "round", "nullif", "coalesce", "length", "char_length", "abs") ||
		p.engine == "postgres" && p.take("octet_length", "cardinality", "array_ndims", "any", "array_remove") ||
		p.engine == "mssql" && p.take("len", "isnull", "charindex", "datalength", "todatetimeoffset"):
		p.args()
	case p.engine == "mssql" && p.take("nchar"):
		p.need("(")
		if p.number(13) < 9 {
			p.fail("expected whitespace")
		}
		p.need(")")
	case p.engine == "mssql" && p.take("isjson"):
		p.need("(")
		p.expr()
		if p.take(",") {
			if !p.take("array", "value", "object") {
				p.fail("invalid JSON type")
			}
		}
		p.need(")")
	case p.engine == "mssql" && p.take("json_path_exists", "json_value"):
		p.need("(")
		p.expr()
		p.need(",")
		if p.here().kind != crmString || !crmPath.MatchString(p.here().text) {
			p.fail("unexpected JSON selector")
		}
		p.i++
		p.need(")")
	case p.engine == "mysql" && p.take("utc_timestamp"):
		p.need("(")
		if !p.take(")") {
			p.number(6)
			p.need(")")
		}
	case p.engine == "postgres" && p.take("timezone"):
		p.args()
	case p.engine == "mysql" && p.take("regexp_like"):
		p.need("(")
		p.expr()
		p.need(",")
		p.pattern()
		if p.take(",") {
			if p.here().text != "'c'" {
				p.fail("unexpected regex flag")
			}
			p.i++
		}
		p.need(")")
	case p.engine == "mssql" && p.take("convert"):
		p.need("(")
		p.dataType()
		p.need(",")
		p.expr()
		p.need(")")
	case p.engine == "mssql" && p.take("newid", "sysutcdatetime", "getutcdate", "sysdatetimeoffset", "getdate") ||
		p.engine == "postgres" && p.take("gen_random_uuid", "now", "clock_timestamp") ||
		p.engine == "mysql" && p.take("uuid", "json_object", "json_array"):
		p.need("(", ")")
	case p.engine == "postgres" && p.take("array"):
		if !p.take("[]") {
			p.need("[")
			for n := 0; ; n++ {
				if n >= 24 || p.here().kind != crmString && p.here().text != "case" {
					p.fail("expected a bounded literal or CASE array")
				}
				p.expr()
				if !p.take(",") {
					break
				}
			}
			p.need("]")
		}
	default:
		if !slices.Contains(p.table.columns, p.ident()) {
			p.fail("expected local column or approved function")
		}
	}
}

var crmPath = regexp.MustCompile("^'[$][[]([0-6])[]]'$")

func (p *crmParser) collation() {
	if p.engine == "mssql" {
		p.need("latin1_general_100_bin2")
		return
	}
	if p.engine != "mysql" {
		p.fail("unapproved collation")
	}
	p.take("=")
	if !p.take("utf8mb4_0900_as_cs", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci", "utf8mb4_0900_bin", "utf8mb4_bin") {
		p.fail("unapproved collation")
	}
}
func (p *crmParser) column() {
	if p.engine == "mssql" && p.take("as") {
		p.need("(")
		p.expr()
		p.need(")")
		p.take("persisted")
		return
	}
	p.dataType()
	for {
		switch {
		case p.take("not"):
			p.need("null")
		case p.take("null", "unique"):
		case p.take("primary"):
			p.need("key")
		case p.take("constraint"):
			p.object()
		case p.take("default"):
			p.expr()
		case p.take("check"):
			p.need("(")
			p.expr()
			p.need(")")
		case p.here().kind == sqlWord && p.here().text == "references":
			p.references()
		case p.engine == "mssql" && p.take("identity"):
			p.need("(")
			if p.number(1) != 1 {
				p.fail("identity seed")
			}
			p.need(",")
			if p.number(1) != 1 {
				p.fail("identity step")
			}
			p.need(")")
		case p.engine == "mysql" && p.take("auto_increment"):
		case p.engine == "mysql" && p.take("character"):
			p.need("set", "utf8mb4")
		case p.take("collate"):
			p.collation()
		case p.engine == "mysql" && p.take("on"):
			p.need("update", "current_timestamp")
			if p.take("(") {
				if !p.take(")") {
					p.number(6)
					p.need(")")
				}
			}
		case p.engine != "mssql" && p.take("generated"):
			by := p.take("by")
			if by {
				p.need("default")
			} else {
				p.need("always")
			}
			p.need("as")
			if p.engine == "postgres" && p.take("identity") {
				if p.take("(") {
					p.need("start", "with")
					if p.number(1) != 1 {
						p.fail("identity start")
					}
					p.need("increment", "by")
					if p.number(1) != 1 {
						p.fail("identity increment")
					}
					p.need(")")
				}
				continue
			}
			if by {
				p.fail("invalid generation")
			}
			p.need("(")
			p.expr()
			p.need(")")
			if p.engine != "mysql" || !p.take("virtual") {
				p.need("stored")
			}
		default:
			return
		}
	}
}

func (p *crmParser) constraint() {
	if p.take("constraint") {
		p.object()
	}
	switch {
	case p.take("primary"):
		p.need("key")
		p.cols(p.table)
	case p.take("unique"):
		if p.engine == "mysql" && p.take("key", "index") && p.here().text != "(" {
			p.object()
		}
		p.cols(p.table)
	case p.engine == "mysql" && p.take("key", "index"):
		p.object()
		p.cols(p.table)
	case p.engine == "mssql" && p.take("index"):
		p.object()
		p.need("nonclustered")
		p.cols(p.table)
	case p.take("foreign"):
		p.need("key")
		p.cols(p.table)
		p.references()
	case p.take("check"):
		p.need("(")
		p.expr()
		p.need(")")
	default:
		p.fail("expected a key or check constraint")
	}
}
func (p *crmParser) create() {
	p.need("create", "table")
	if p.ident() != strings.ToLower(p.table.name) {
		p.fail("unexpected table")
	}
	p.need("(")
	n := 0
	p.objects = map[string]bool{}
	for {
		if n < len(p.table.columns) && p.here().text == p.table.columns[n] {
			if p.ident() != p.table.columns[n] {
				p.fail("column spelling changed")
			}
			p.column()
			n++
		} else {
			p.constraint()
		}
		if !p.take(",") {
			break
		}
	}
	if n != len(p.table.columns) {
		p.fail("missing column")
	}
	p.need(")")
	if p.engine == "mysql" {
		if p.take("engine") {
			p.take("=")
			p.need("innodb")
		}
		if p.take("default", "charset", "character") {
			prev := p.toks[p.i-1].text
			if prev == "default" && !p.take("charset") {
				p.need("character", "set")
			} else if prev == "character" {
				p.need("set")
			}
			p.take("=")
			p.need("utf8mb4")
		}
		if p.take("collate") {
			p.collation()
		}
	}
	p.need(";")
}
func parseFullCRM(engine, sql string, spec crmSpec) (result parsedDDL, err error) {
	defer func() {
		if v := recover(); v != nil {
			failure, ok := v.(crmSyntax)
			if !ok {
				panic(v)
			}
			result = parsedDDL{}
			err = fmt.Errorf("full CRM policy: %s", failure)
		}
	}()
	if len(spec.tables) != 15 {
		return parsedDDL{}, fmt.Errorf("incomplete source fixture")
	}
	tokens, err := crmLex(engine, sql)
	if err != nil {
		return parsedDDL{}, err
	}
	p := crmParser{toks: tokens, spec: spec, engine: engine, script: sql}
	result.createAt = map[int]string{}
	for i, tbl := range spec.tables {
		p.ti, p.table = i, tbl
		start := p.here().start
		p.create()
		name := strings.ToLower(tbl.name)
		result.createAt[i] = name
		result.order = append(result.order, name)
		result.spans = append(result.spans, StatementSpan{start, p.toks[p.i-1].end})
	}
	// Only PostgreSQL needs separate CREATE INDEX statements. Restrict
	// each to the exact name, owner and single key from the pinned MySQL file.
	if engine == "postgres" {
		for _, idx := range spec.indexes {
			start := p.here().start
			p.need("create", "index")
			if p.ident() != idx.name {
				p.fail("expected fixture index name")
			}
			p.need("on")
			if p.ident() != idx.table {
				p.fail("expected fixture index owner")
			}
			p.need("(")
			if p.ident() != idx.col {
				p.fail("expected fixture index column")
			}
			p.need(")", ";")
			result.spans = append(result.spans, StatementSpan{start, p.toks[p.i-1].end})
		}
	}
	if p.i != len(tokens) || engine == "mysql" && !allowedMySQLProgram(result) {
		return parsedDDL{}, fmt.Errorf("extra statements or invalid table identity")
	}
	return result, nil
}
