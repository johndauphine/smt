package migration

import (
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/johndauphine/smt/internal/logging"
)

const maxTypedValueBytes = 4096

var postgresTypeNames = []string{"text", "varchar", "bytea", "date", "time", "timestamp", "int2", "int4", "int8", "numeric", "uuid", "jsonb", "float4", "float8", "bpchar"}

func boundKind(kind ValueKind) bool {
	switch kind {
	case Int64, Text, Bytes, Date, Time, LocalTimestamp, Boolean, OffsetTimestamp:
		return true
	default:
		return false
	}
}

func typedLexical(kind ValueKind, text string) bool {
	if len(text) > maxTypedValueBytes {
		return false
	}
	switch kind {
	case Text:
		return utf8.ValidString(text) && !strings.ContainsRune(text, 0)
	case Bytes:
		decoded, err := hex.DecodeString(text)
		return err == nil && hex.EncodeToString(decoded) == text
	case Date, Time, LocalTimestamp:
		return temporalValue(kind, text)
	case Boolean:
		return text == "true" || text == "false"
	case OffsetTimestamp:
		_, ok := offsetInstant(text)
		return ok
	default:
		return false
	}
}

// maxOffsetMinutes is the widest offset both PostgreSQL and SQL Server
// datetimeoffset accept: ±14:00.
const maxOffsetMinutes = 14 * 60

// offsetInstant parses an offset timestamp: a local timestamp as
// temporalValue accepts it, then "Z" or ±HH:MM. The instant must fall in
// years 0001 to 9999 in UTC, where every engine can hold it.
func offsetInstant(text string) (time.Time, bool) {
	base := strings.TrimSuffix(text, "Z")
	if base == text {
		if len(text) < 6 {
			return time.Time{}, false
		}
		base = text[:len(text)-6]
		offset := text[len(text)-6:]
		if offset[0] != '+' && offset[0] != '-' || offset[3] != ':' {
			return time.Time{}, false
		}
		h, herr := strconv.Atoi(offset[1:3])
		m, merr := strconv.Atoi(offset[4:6])
		if herr != nil || merr != nil || !ddlDigit(offset[1]) || !ddlDigit(offset[2]) ||
			!ddlDigit(offset[4]) || !ddlDigit(offset[5]) || m > 59 || h*60+m > maxOffsetMinutes {
			return time.Time{}, false
		}
	}
	if !temporalValue(LocalTimestamp, base) {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return time.Time{}, false
	}
	utc := parsed.UTC()
	return utc, utc.Year() >= 1 && utc.Year() <= 9999
}

func temporalValue(kind ValueKind, value string) bool {
	var layout string
	date := kind == Date || kind == LocalTimestamp
	if date && (len(value) < 10 || value[:4] == "0000") {
		return false
	}
	switch kind {
	case Date:
		layout = "2006-01-02"
	case Time:
		layout = "15:04:05"
	case LocalTimestamp:
		layout = "2006-01-02T15:04:05"
	}
	base, fraction, hasFraction := strings.Cut(value, ".")
	if hasFraction {
		if kind == Date || len(fraction) < 1 || len(fraction) > 7 {
			return false
		}
		for i := range len(fraction) {
			if !ddlDigit(fraction[i]) {
				return false
			}
		}
	}
	parsed, err := time.Parse(layout, base)
	return err == nil && parsed.Format(layout) == base
}

type typedShape struct {
	kind              ValueKind
	length, timeScale int64
	// neutral marks a character column under an allowlisted collation (see
	// neutralCollationAllowed). Its test values are confined to lowercase
	// ASCII letters and digits (see neutralText), so those collations
	// compare them for equality as binary does and every engine measures
	// their length in the same unit. native is the source base type and length
	// counts characters (-1 for an unbounded type).
	neutral bool
	joined  bool // read-only concatenation of two neutral inputs
	native  string
	// special distinguishes native domains sharing a text or byte binding.
	special string
	members string // ordered, validated MySQL ENUM or SET members
	check   string // a recognized same-column text predicate
}

// maxNeutralLength bounds portable neutral columns. SQL Server's
// largest bounded NVARCHAR is 4000, so a longer source bound would render as
// an unbounded target type and no longer share its length.
const maxNeutralLength = 4000

// Cross-engine byte budgets for neutral text (see typedPairAllowed).
// maxKeyColumnBytes covers the widest other key column in scope, a
// DECIMAL(38) at 17 bytes. maxNeutralRowBytes leaves room under MySQL's
// 65,535-byte row for the table's other columns.
const (
	maxKeyBytes        = 900
	maxMySQLKeyBytes   = 3072
	maxKeyColumnBytes  = 17
	maxNeutralRowBytes = 60000
)

// neutralText reports whether text is a valid test value for a neutral
// column of the given length: lowercase ASCII letters and digits only, at
// most length characters when the column is bounded. Under that alphabet
// binary, case-insensitive, accent-insensitive, PAD SPACE and NO PAD
// collations agree on equality, and one character is one byte, one UTF-16
// unit and one code point.
func neutralText(text string, length int64) bool {
	if len(text) > maxTypedValueBytes || length >= 0 && int64(len(text)) > length {
		return false
	}
	for i := range len(text) {
		if c := text[i]; (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// typedValueFits reports whether a concrete value belongs to a typed
// column's domain, including the neutral alphabet for neutral text.
func typedValueFits(shape typedShape, value Value) bool {
	if shape.kind == Number {
		return value.Kind == Number && validNumber(value.Text)
	}
	return value.Kind == shape.kind && typedLexical(value.Kind, value.Text) &&
		shape.accepts(value.Text)
}

// neutralTextShape recognizes a character column that SMT admits only with
// neutral test values: any collation outside the binary shapes above, and
// also the binary collations on bounded types, which is how SMT's own
// scratch rebuild declares a bounded neutral column. Fixed-width char types
// stay out: their padding differs by engine. The binary shapes take
// precedence (see columnTypedShape).
func neutralTextShape(engine string, col ColumnFact) (typedShape, bool) {
	typ := strings.ToLower(strings.TrimSpace(col.NativeType))
	bounded := func(native string, chars int64) (typedShape, bool) {
		// The larger declarations have same-engine coverage. A
		// cross-engine request still uses the portable bound below.
		if chars < 1 || chars > 8000 || native == "nvarchar" && chars > maxNeutralLength {
			return typedShape{}, false
		}
		return typedShape{kind: Text, length: chars, neutral: true, native: native}, true
	}
	unbounded := func(native string) (typedShape, bool) {
		return typedShape{kind: Text, length: -1, neutral: true, native: native}, true
	}
	switch engine {
	case "postgres":
		if !neutralCollationAllowed(engine, col.Collation) {
			return typedShape{}, false
		}
		if typ == "text" && col.Length == nil {
			return unbounded("text")
		}
		if col.Length != nil && typ == fmt.Sprintf("character varying(%d)", *col.Length) {
			return bounded("character varying", *col.Length)
		}
	case "mssql":
		if !neutralCollationAllowed(engine, col.Collation) || col.Length == nil {
			return typedShape{}, false
		}
		// sys.columns.max_length counts bytes: two per NVARCHAR character.
		switch {
		case (typ == "nvarchar" || typ == "varchar") && *col.Length == -1:
			return unbounded(typ)
		case typ == "nvarchar" && *col.Length > 0 && *col.Length%2 == 0:
			return bounded(typ, *col.Length/2)
		case typ == "varchar" && *col.Length > 0:
			return bounded(typ, *col.Length)
		}
	case "mysql":
		if !neutralCollationAllowed(engine, col.Collation) {
			return typedShape{}, false
		}
		switch {
		case typ == "tinytext":
			return bounded(typ, 255)
		case typ == "text" || typ == "mediumtext" || typ == "longtext":
			return unbounded(typ)
		case col.Length != nil && typ == fmt.Sprintf("varchar(%d)", *col.Length):
			return bounded("varchar", *col.Length)
		}
	}
	return typedShape{}, false
}

// neutralMySQLCollations lists the MySQL collations whose equality on the
// neutral alphabet is plain character identity: no contractions, expansions
// or letter merges among a-z and 0-9.
var neutralMySQLCollations = map[string]bool{
	"utf8mb4_0900_ai_ci": true, "utf8mb4_0900_as_ci": true, "utf8mb4_0900_as_cs": true,
	"utf8mb4_0900_bin": true, "utf8mb4_bin": true, "utf8mb4_general_ci": true,
	"utf8mb4_unicode_ci": true, "utf8mb4_unicode_520_ci": true,
	"utf8mb3_general_ci": true, "utf8mb3_unicode_ci": true, "utf8mb3_bin": true,
	// MySQL 5.7 spells the utf8mb3 collations utf8_.
	"utf8_general_ci": true, "utf8_unicode_ci": true, "utf8_bin": true,
	"latin1_swedish_ci": true, "latin1_general_ci": true, "latin1_general_cs": true,
	"latin1_bin": true, "ascii_general_ci": true, "ascii_bin": true,
}

// neutralSourceRepertoire ranks a neutral source column's character
// repertoire (see repUnicode) and reports whether its bounded length counts
// bytes: always Unicode on PostgreSQL (whose encoding SMT checks
// separately); on SQL Server, NVARCHAR is Unicode, VARCHAR under a _UTF8
// collation is Unicode counted in bytes, and other VARCHAR is code page
// 1252; on MySQL, the collation's character set, with TINYTEXT counted in
// bytes.
func neutralSourceRepertoire(engine string, col ColumnFact) (int, bool) {
	typ := strings.ToLower(strings.TrimSpace(col.NativeType))
	switch engine {
	case "mssql":
		switch {
		case typ == "nvarchar":
			return repUnicode, false
		case strings.Contains(strings.ToUpper(col.Collation), "_UTF8"):
			return repUnicode, col.Length != nil && *col.Length > 0
		}
		return repSingleByte, false
	case "mysql":
		// TINYTEXT counts 255 bytes, which differ from characters only in
		// a multi-byte character set.
		charset, _, _ := strings.Cut(strings.ToLower(col.Collation), "_")
		rep := mysqlRepertoire(charset)
		return rep, typ == "tinytext" && rep >= repBMP
	}
	return repUnicode, false
}

// mysqlBinaryCollation is the binary collation SMT's source rebuild uses
// for a bounded neutral MySQL column, keeping its character set so that
// keys and rows keep their byte widths.
func mysqlBinaryCollation(col ColumnFact) (charset, collation string) {
	charset, _, _ = strings.Cut(strings.ToLower(col.Collation), "_")
	switch charset {
	case "utf8mb4":
		return charset, mysqlTextCollation
	case "utf8":
		return "utf8mb3", "utf8mb3_bin"
	}
	return charset, charset + "_bin"
}

// neutralSourceTier ranks an unbounded neutral source column's capacity.
func neutralSourceTier(engine string, col ColumnFact) int {
	if engine == "mysql" {
		switch strings.ToLower(strings.TrimSpace(col.NativeType)) {
		case "text":
			return tierText
		case "mediumtext":
			return tierMedium
		}
	}
	return tierMax
}

// neutralCollationAllowed reports whether a column collation keeps equality
// on neutral values identical to byte equality. Language tailorings can
// merge sequences (Hungarian "ccs" equals "cscs"), so only allowlisted
// collations qualify. PostgreSQL deterministic collations compare equal
// only for equal bytes; the catalog query marks the others
// "nondeterministic:" so they never reach the "other:" prefix.
func neutralCollationAllowed(engine, collation string) bool {
	switch engine {
	case "postgres":
		return strings.HasPrefix(collation, "other:")
	case "mssql":
		// SQL Server collation names are case-insensitive.
		// Both families use code page 1252 for VARCHAR; the SQL_ family is
		// limited to its CP1 (1252) members.
		upper := strings.ToUpper(collation)
		return strings.HasPrefix(upper, "LATIN1_GENERAL_") || strings.HasPrefix(upper, "SQL_LATIN1_GENERAL_CP1_")
	case "mysql":
		return neutralMySQLCollations[collation]
	}
	return false
}

const (
	sqlServerTextCollation = "Latin1_General_100_BIN2"
	mysqlTextCollation     = "utf8mb4_0900_bin"
)

func columnTypedShape(engine string, col ColumnFact) (typedShape, bool) {
	if booleanColumn(engine, col) {
		return typedShape{kind: Boolean}, true
	}
	if shape, ok := binaryTypedShape(engine, col); ok {
		return shape, true
	}
	if s, ok := structuredShape(engine, col); ok {
		return s, true
	}
	shape, ok := neutralTextShape(engine, col)
	shape.joined = ok && col.Computed != ""
	return shape, ok
}

// booleanColumn recognizes each engine's boolean: PostgreSQL boolean,
// SQL Server bit and MySQL's tinyint(1) convention (signed, as `smt
// create` reads it through driver.Column.DisplayWidth). Its values are
// true and false, compared by value; MySQL may store other integers in
// tinyint(1), but test values only ever bind true or false.
func booleanColumn(engine string, col ColumnFact) bool {
	typ := strings.ToLower(strings.TrimSpace(col.NativeType))
	if col.Collation != "" || col.Computed != "" || col.StoredComputed {
		return false
	}
	switch engine {
	case "postgres":
		return typ == "boolean"
	case "mssql":
		return typ == "bit"
	case "mysql":
		return typ == "tinyint(1)" && !col.Unsigned
	}
	return false
}

// binaryTypedShape recognizes the original allowlisted shapes: binary
// collated text, binary, date and local temporal types.
func binaryTypedShape(engine string, col ColumnFact) (typedShape, bool) {
	typ := strings.ToLower(strings.TrimSpace(col.NativeType))
	if engine != "postgres" {
		// SQL Server exposes the base type and byte width separately. MySQL
		// exposes COLUMN_TYPE including the fractional precision.
		switch engine {
		case "mssql":
			if col.Length != nil && *col.Length == -1 {
				switch {
				case typ == "nvarchar" && col.Collation == sqlServerTextCollation:
					return typedShape{kind: Text, length: -1}, true
				case typ == "varbinary" && col.Collation == "":
					return typedShape{kind: Bytes}, true
				}
			}
		case "mysql":
			switch {
			case typ == "longtext" && col.Collation == mysqlTextCollation:
				return typedShape{kind: Text, length: -1}, true
			case typ == "longblob" && col.Collation == "":
				return typedShape{kind: Bytes}, true
			}
		default:
			return typedShape{}, false
		}
		if col.Collation == "" {
			if typ == "date" {
				return typedShape{kind: Date}, true
			}
			if col.TimeScale != nil && *col.TimeScale >= 0 && (*col.TimeScale <= 6 || engine == "mssql" && *col.TimeScale == 7) {
				n := *col.TimeScale
				if engine == "mssql" && typ == "time" ||
					engine == "mysql" && (typ == fmt.Sprintf("time(%d)", n) || n == 0 && typ == "time") {
					return typedShape{kind: Time, timeScale: n}, true
				}
				if engine == "mssql" && typ == "datetimeoffset" {
					return typedShape{kind: OffsetTimestamp, timeScale: n}, true
				}
				if engine == "mssql" && typ == "datetime2" ||
					engine == "mysql" && (typ == fmt.Sprintf("datetime(%d)", n) || n == 0 && typ == "datetime") {
					return typedShape{kind: LocalTimestamp, timeScale: n}, true
				}
			}
		}
		return typedShape{}, false
	}
	base, detail, mod := strings.Cut(typ, "(")
	base = strings.TrimSpace(base)
	if mod {
		modifier, suffix, ok := strings.Cut(detail, ")")
		n, err := strconv.ParseInt(modifier, 10, 64)
		if !ok || err != nil || strconv.FormatInt(n, 10) != modifier {
			return typedShape{}, false
		}
		if strings.HasPrefix(base, "time") && (col.TimeScale == nil || n != *col.TimeScale) ||
			(strings.HasPrefix(base, "varchar") || base == "character varying") && (col.Length == nil || n != *col.Length) {
			return typedShape{}, false
		}
		if suffix = strings.TrimSpace(suffix); suffix != "" {
			base += " " + suffix
		}
	}
	switch base {
	case "text", "varchar", "character varying":
		if col.Collation != "pg_catalog.C" || base == "text" && col.Length != nil {
			break
		}
		if col.Length == nil && !mod {
			return typedShape{kind: Text, length: -1}, true
		}
		if col.Length != nil && *col.Length >= 1 && *col.Length <= maxTypedValueBytes && mod {
			return typedShape{kind: Text, length: *col.Length}, true
		}
	case "bytea":
		if !mod && col.Collation == "" {
			return typedShape{kind: Bytes}, true
		}
	case "date":
		if !mod && col.Collation == "" {
			return typedShape{kind: Date}, true
		}
	case "timestamp with time zone":
		if col.Collation == "" && col.TimeScale != nil && *col.TimeScale >= 0 && *col.TimeScale <= 6 {
			return typedShape{kind: OffsetTimestamp, timeScale: *col.TimeScale}, true
		}
	case "time without time zone", "timestamp without time zone":
		if col.Collation == "" && col.TimeScale != nil && *col.TimeScale >= 0 && *col.TimeScale <= 6 {
			kind := Time
			if base == "timestamp without time zone" {
				kind = LocalTimestamp
			}
			return typedShape{kind: kind, timeScale: *col.TimeScale}, true
		}
	}
	return typedShape{}, false
}

func scratchTypeSQL(engine string, col ColumnFact) (string, error) {
	shape, ok := columnTypedShape(engine, col)
	if !ok {
		return numericTypeSQL(engine, col)
	}
	if shape.special != "" {
		return shape.declaration(engine), nil
	}
	switch shape.kind {
	case Text:
		if shape.neutral && shape.length > 0 {
			// The rebuild keeps the source repertoire, because it is parsed
			// like a candidate (see neutralDeclFits). Single-byte sources
			// stay single-byte.
			n := strconv.FormatInt(shape.length, 10)
			if rep, _ := neutralSourceRepertoire(engine, col); engine == "mssql" && rep == repUnicode {
				return "NVARCHAR(" + n + ")", nil
			}
			return "VARCHAR(" + n + ")", nil
		}
		switch engine {
		case "mssql":
			return "NVARCHAR(MAX)", nil
		case "mysql":
			return "LONGTEXT", nil
		}
		if shape.neutral {
			return "TEXT", nil
		}
		if shape.length == -1 {
			if strings.EqualFold(col.NativeType, "text") {
				return "TEXT", nil
			}
			return "VARCHAR", nil
		}
		return "VARCHAR(" + strconv.FormatInt(shape.length, 10) + ")", nil
	case Bytes:
		switch engine {
		case "mssql":
			return "VARBINARY(MAX)", nil
		case "mysql":
			return "LONGBLOB", nil
		}
		return "BYTEA", nil
	case Date:
		return "DATE", nil
	case Boolean:
		switch engine {
		case "mssql":
			return "BIT", nil
		case "mysql":
			return "TINYINT(1)", nil
		}
		return "BOOLEAN", nil
	case Time:
		if engine != "postgres" {
			return fmt.Sprintf("TIME(%d)", shape.timeScale), nil
		}
		return fmt.Sprintf("TIME(%d) WITHOUT TIME ZONE", shape.timeScale), nil
	case LocalTimestamp:
		switch engine {
		case "mssql":
			return fmt.Sprintf("DATETIME2(%d)", shape.timeScale), nil
		case "mysql":
			return fmt.Sprintf("DATETIME(%d)", shape.timeScale), nil
		}
		return fmt.Sprintf("TIMESTAMP(%d) WITHOUT TIME ZONE", shape.timeScale), nil
	case OffsetTimestamp:
		switch engine {
		case "mssql":
			return fmt.Sprintf("DATETIMEOFFSET(%d)", shape.timeScale), nil
		case "postgres":
			return fmt.Sprintf("TIMESTAMP(%d) WITH TIME ZONE", shape.timeScale), nil
		}
		return "", fmt.Errorf("offset timestamps have no %s shape", engine)
	default:
		panic("unexpected typed domain")
	}
}

func columnFact(table Table, name string) (ColumnFact, bool) {
	for _, col := range table.ColumnFacts {
		if col.Name == name {
			return col, true
		}
	}
	return ColumnFact{}, false
}

func actionValueAllowed(engine string, table Table, column string, value Value) bool {
	fact, present := columnFact(table, column)
	if value.Kind == Null {
		return true
	}
	if shape, ok := checkedDomain(engine, table, fact); ok {
		if value.Kind == Reference {
			return true
		}
		return typedValueFits(shape, value)
	}
	return (!present || numericType(fact.NativeType)) && (value.Kind == Int64 || value.Kind == Number || value.Kind == Reference)
}

func nativeValue(value Value) (any, error) {
	switch value.Kind {
	case Int64:
		return (Parameter{Value: value}).NativeInt64()
	case Text, Date, Time, LocalTimestamp, OffsetTimestamp:
		// Engines parse an offset timestamp's explicit offset, so the
		// instant does not depend on the session time zone.
		if typedLexical(value.Kind, value.Text) {
			return value.Text, nil
		}
	case Bytes:
		if typedLexical(Bytes, value.Text) {
			return hex.DecodeString(value.Text)
		}
	case Boolean:
		// Every driver binds a Go bool to its engine's boolean: true or
		// false on PostgreSQL, 1 or 0 for SQL Server bit and MySQL tinyint.
		if typedLexical(Boolean, value.Text) {
			return value.Text == "true", nil
		}
	}
	return nil, fmt.Errorf("unsupported wire parameter")
}

func canonicalTyped(value Value) Value {
	if value.Kind == OffsetTimestamp {
		// Compare as an instant: UTC, trailing fractional zeros trimmed.
		if instant, ok := offsetInstant(value.Text); ok {
			value.Text = instant.Format(time.RFC3339Nano)
		}
		return value
	}
	if value.Kind == Time || value.Kind == LocalTimestamp {
		if base, frac, ok := strings.Cut(value.Text, "."); ok {
			frac = strings.TrimRight(frac, "0")
			value.Text = base
			if frac != "" {
				value.Text += "." + frac
			}
		}
	}
	return value
}

func temporalCast(placeholder string, kind ValueKind) string {
	var native string
	switch kind {
	case Date:
		native = "date"
	case Time:
		native = "time without time zone"
	case LocalTimestamp:
		native = "timestamp without time zone"
	case OffsetTimestamp:
		native = "timestamp with time zone"
	default:
		return placeholder
	}
	// The first cast gives the wire parameter PostgreSQL's text type. The
	// server parses the strict ISO value and applies the actual column typmod.
	return "CAST(CAST(" + placeholder + " AS pg_catalog.text) AS " + native + ")"
}

func typedPairAllowed(c Catalog, target string) bool {
	return pairDomainsAllowed(c, target, false)
}

func pairDomainsAllowed(c Catalog, target string, shared bool) bool {
	if c.Engine == target {
		return true
	}
	// refuse logs why the pair is refused, for operators reading a run at
	// debug verbosity.
	refuse := func(format string, args ...any) bool {
		logging.Debug("typed pair to "+target+": "+format, args...)
		return false
	}
	for _, t := range c.Tables {
		// MySQL has no offset timestamp: its TIMESTAMP reads back in the
		// session time zone. A pair that would hold one there is refused.
		for _, col := range t.ColumnFacts {
			if shape, ok := columnTypedShape(c.Engine, col); ok && !shared && shape.kind == OffsetTimestamp && target == "mysql" {
				return refuse("offset timestamp %q.%q has no MySQL shape", t.Name, col.Name)
			}
		}
		// Neutral text shares its length unit and comparison semantics on
		// every engine, but keys and rows still meet byte limits. A
		// cross-engine key may hold no unbounded neutral column, and must fit
		// SQL Server's 900-byte key at two bytes a neutral character and
		// maxKeyColumnBytes for each other column (MySQL's 3072-byte key at
		// four bytes a character is then also met). A MySQL row must fit
		// its 65,535 bytes at four bytes a bounded neutral character.
		var rowBytes int64
		for _, col := range t.ColumnFacts {
			if shape, ok := columnTypedShape(c.Engine, col); ok && shape.neutral && shape.length > 0 {
				rowBytes += 4*shape.length + 2
			}
		}
		if target == "mysql" && rowBytes > maxNeutralRowBytes {
			return refuse("table %q exceeds the MySQL neutral row budget", t.Name)
		}
		for _, obj := range t.Objects {
			var keyBytes int64
			for _, name := range obj.Columns {
				col, _ := columnFact(t, name)
				shape, ok := columnTypedShape(c.Engine, col)
				switch {
				case shared && ok && (shape.kind == Bytes && shape.length == 0 || shape.kind == Text && shape.length <= 0 && shape.special != "uuid"):
					return refuse("%q on %q keys a large value %q", obj.Name, t.Name, name)
				case ok && shape.neutral && shape.length < 0:
					return refuse("%q on %q keys unbounded neutral text %q", obj.Name, t.Name, name)
				case ok && (shape.neutral || shared && shape.kind == Text && shape.length > 0):
					keyBytes += 2 * shape.length
				default:
					keyBytes += maxKeyColumnBytes
				}
			}
			switch {
			case obj.Kind == CheckObject:
			case obj.Kind != ForeignObject && keyBytes > maxKeyBytes:
				return refuse("%q on %q exceeds the key budget", obj.Name, t.Name)
			case obj.Kind == ForeignObject && target == "mysql" && 2*keyBytes > maxMySQLKeyBytes:
				// MySQL indexes every foreign key: 3072 bytes at four bytes
				// a neutral character (twice the two-byte count above).
				return refuse("%q on %q exceeds the MySQL foreign key budget", obj.Name, t.Name)
			}
		}
		for _, col := range t.ColumnFacts {
			shape, ok := columnTypedShape(c.Engine, col)
			if shared {
				if !sharedColumnAllowed(c.Engine, col, shape, ok) {
					return refuse("unsupported shared insert column %q.%q", t.Name, col.Name)
				}
				continue
			}
			if columnCheck(c.Engine, t, col.Name) != "" {
				return refuse("text check on %q.%q requires matching collation semantics", t.Name, col.Name)
			}
			if shape.joined || shape.neutral && shape.length > maxNeutralLength {
				return refuse("wide neutral column %q.%q needs a matching engine", t.Name, col.Name)
			}
			if !ok || shape.neutral && shape.special == "" {
				continue
			}
			if shape.special != "" {
				if shape.special == "uuid" && target != "mysql" {
					continue
				}
				return refuse("native %s column %q.%q requires a matching engine", shape.special, t.Name, col.Name)
			}
			// Only the large-value text domain is portable. In particular,
			// VARCHAR(n) does not have a shared unit of length across engines.
			if shape.timeScale > 6 || shape.kind == Time || shape.kind == Text && (shape.length != -1 ||
				c.Engine == "postgres" && !strings.EqualFold(col.NativeType, "text")) {
				return refuse("%s column %q.%q is not portable", shape.kind, t.Name, col.Name)
			}
			if shape.kind == Text || shape.kind == Bytes {
				for _, obj := range t.Objects {
					if slices.Contains(obj.Columns, col.Name) {
						return refuse("%q on %q keys large %s column %q", obj.Name, t.Name, shape.kind, col.Name)
					}
				}
			}
		}
	}
	return true
}

func hasTypedColumns(c Catalog) bool {
	for _, table := range c.Tables {
		for _, col := range table.ColumnFacts {
			if _, ok := columnTypedShape(c.Engine, col); ok {
				return true
			}
		}
	}
	return false
}

func referenceTypeAllowed(c Catalog, table Table, column string, value Value) bool {
	if value.Kind != Reference || c.Version == 0 {
		return true
	}
	from, _ := c.table(value.From)
	source, _ := columnFact(from, value.Column)
	destination, _ := columnFact(table, column)
	origin, typedSource := checkedDomain(c.Engine, from, source)
	target, typedTarget := checkedDomain(c.Engine, table, destination)
	if origin.check != target.check {
		return false
	}
	if typedSource || typedTarget {
		if origin.kind == Number || target.kind == Number || origin.joined || target.joined {
			return false
		}
		if origin.special != "" || target.special != "" {
			return typedSource && typedTarget && origin == target
		}
		// A neutral destination accepts only values that are neutral and
		// short enough for it, so the origin must be neutral and no longer.
		if target.neutral && (!origin.neutral || target.length >= 0 && (origin.length < 0 || origin.length > target.length)) {
			return false
		}
		return typedSource && typedTarget && origin.kind == target.kind
	}
	shape, err := numericColumnShape(c.Engine, source)
	return err == nil && shape.bits > 0 && (!shape.unsigned || shape.bits < 64)
}
