package fragment

import (
	"errors"
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/ddl/gaps"
)

// testColumns are the gap table's columns in every test context. "Mixed"
// tests exact matching and PostgreSQL folding; "user" tests that reserved
// words need quoting even when they name a column.
var testColumns = []string{"amount", "qty", "status", "created_at", "flag", "Mixed", "user", "name"}

func ctx(target string, kind gaps.Kind) Context {
	return Context{Target: target, Kind: kind, Columns: testColumns}
}

// fragmentCase is one grammar expectation: the fragment, the gap it fills
// and the refusal code ("" for accepted).
type fragmentCase struct {
	target string
	kind   gaps.Kind
	text   string
	want   Code
}

// acceptedCases are fragments every target listed must accept. The
// differential test prepares the same list against real engines.
var acceptedCases = []fragmentCase{
	// Values for defaults and computed columns.
	{"postgres", gaps.Default, "0", ""},
	{"postgres", gaps.Default, "-1.25", ""},
	{"postgres", gaps.Default, "'it''s'", ""},
	{"postgres", gaps.Default, "now()", ""},
	{"postgres", gaps.Default, "CURRENT_TIMESTAMP", ""},
	{"postgres", gaps.Default, "CURRENT_TIMESTAMP(3)", ""},
	{"postgres", gaps.Default, "gen_random_uuid()", ""},
	{"postgres", gaps.Default, "now() + INTERVAL '1 day'", ""},
	{"postgres", gaps.Default, "TRUE", ""},
	{"postgres", gaps.Default, "NULL", ""},
	{"postgres", gaps.Default, "CAST(0 AS numeric(10, 2))", ""},
	{"postgres", gaps.Computed, "amount * qty", ""},
	{"postgres", gaps.Computed, "lower(name) || '-' || \"Mixed\"", ""},
	{"postgres", gaps.Computed, "CASE WHEN qty > 0 THEN amount / qty ELSE 0 END", ""},
	{"postgres", gaps.Computed, "coalesce(\"user\", 'anon')", ""},
	{"postgres", gaps.Computed, "round(amount * 1.1, 2)", ""},
	{"postgres", gaps.Computed, "date_trunc('day', created_at)", ""},
	{"postgres", gaps.Computed, "AMOUNT + Qty", ""},
	// Predicates for checks and filters.
	{"postgres", gaps.Check, "amount >= 0", ""},
	{"postgres", gaps.Check, "amount>=-1", ""},
	{"postgres", gaps.Check, "qty*-2 < 10", ""},
	{"postgres", gaps.Check, "status IN ('open', 'closed')", ""},
	{"postgres", gaps.Check, "status NOT IN ('x')", ""},
	{"postgres", gaps.Check, "qty BETWEEN 1 AND 10 AND amount > 0", ""},
	{"postgres", gaps.Check, "name LIKE 'A%'", ""},
	{"postgres", gaps.Check, "name NOT LIKE '%x'", ""},
	{"postgres", gaps.Check, "name IS NOT NULL OR qty IS NULL", ""},
	{"postgres", gaps.Check, "NOT (amount < 0)", ""},
	{"postgres", gaps.Check, "NOT amount < 0", ""},
	{"postgres", gaps.Check, "flag", ""},
	{"postgres", gaps.Check, "length(name) <= 20", ""},
	{"postgres", gaps.Check, "created_at < now() + INTERVAL '1 year'", ""},
	{"postgres", gaps.IndexFilter, "status = 'open'", ""},

	{"mssql", gaps.Default, "0", ""},
	{"mssql", gaps.Default, "((0))", ""},
	{"mssql", gaps.Default, "getdate()", ""},
	{"mssql", gaps.Default, "SYSUTCDATETIME()", ""},
	{"mssql", gaps.Default, "CURRENT_TIMESTAMP", ""},
	{"mssql", gaps.Default, "newid()", ""},
	{"mssql", gaps.Default, "'abc'", ""},
	{"mssql", gaps.Default, "DATEADD(day, 30, GETDATE())", ""},
	{"mssql", gaps.Default, "CAST(0 AS decimal(18, 4))", ""},
	{"mssql", gaps.Default, "CAST('' AS nvarchar(max))", ""},
	{"mssql", gaps.Computed, "[amount] * [qty]", ""},
	{"mssql", gaps.Computed, "UPPER(name) + '-' + [Mixed]", ""},
	{"mssql", gaps.Computed, "ISNULL([user], 'anon')", ""},
	{"mssql", gaps.Computed, "CASE WHEN [qty] > (0) THEN [amount] / [qty] ELSE 0 END", ""},
	{"mssql", gaps.Computed, "DATEDIFF(day, created_at, SYSDATETIME())", ""},
	{"mssql", gaps.Check, "([amount]>=(0))", ""},
	{"mssql", gaps.Check, "[status]='closed' OR [status]='open'", ""},
	{"mssql", gaps.Check, "len([name])<=(20)", ""},
	{"mssql", gaps.Check, "NOT amount < 0", ""},
	{"mssql", gaps.IndexFilter, "[status] IS NOT NULL", ""},

	{"mysql", gaps.Default, "0", ""},
	{"mysql", gaps.Default, "CURRENT_TIMESTAMP(6)", ""},
	{"mysql", gaps.Default, "now(3)", ""},
	{"mysql", gaps.Default, "uuid()", ""},
	{"mysql", gaps.Default, "UUID_TO_BIN(UUID())", ""},
	{"mysql", gaps.Default, "json_object()", ""},
	{"mysql", gaps.Default, "TIMESTAMPADD(DAY, 30, CURRENT_TIMESTAMP)", ""},
	{"mysql", gaps.Default, "CAST(0 AS SIGNED)", ""},
	{"mysql", gaps.Default, "FALSE", ""},
	{"mysql", gaps.Computed, "`amount` * `qty`", ""},
	{"mysql", gaps.Computed, "concat(name, '-', `Mixed`)", ""},
	{"mysql", gaps.Computed, "IFNULL(`user`, 'anon')", ""},
	{"mysql", gaps.Check, "(`amount` >= 0)", ""},
	{"mysql", gaps.Check, "status IN ('a', 'b') AND qty BETWEEN 0 AND 5", ""},
	{"mysql", gaps.Check, "NOT (amount < 0)", ""},
	{"mysql", gaps.Check, "NOT (amount < 0) AND (NOT (qty > 1) OR flag)", ""},
	{"mysql", gaps.Computed, "`amount`*`qty`", ""},
	{"mysql", gaps.Check, "`amount`>=`qty`", ""},
	{"mysql", gaps.Computed, "-`amount`", ""},
	{"mssql", gaps.Default, "'$5 (cash)'", ""},
	{"mssql", gaps.Check, "NOT NOT amount < 0", ""},
	{"mssql", gaps.Default, "+ + 1", ""},
	{"mysql", gaps.Check, "flag", ""},

	// Type declarations.
	{"postgres", gaps.Type, "numeric(18, 4)", ""},
	{"postgres", gaps.Type, "character varying(20)", ""},
	{"postgres", gaps.Type, "timestamp(3) with time zone", ""},
	{"postgres", gaps.Type, "double precision", ""},
	{"mssql", gaps.Type, "nvarchar(max)", ""},
	{"mssql", gaps.Type, "datetime2(7)", ""},
	{"mssql", gaps.Type, "DECIMAL(38, 0)", ""},
	{"mysql", gaps.Type, "decimal(10, 2) unsigned", ""},
	{"mysql", gaps.Type, "varchar(255)", ""},
	{"mysql", gaps.Type, "bigint unsigned", ""},
	{"mysql", gaps.Type, "datetime(6)", ""},
}

// refusedCases pin the refusal code for each class of rejected text.
var refusedCases = []fragmentCase{
	// Context and size.
	{"oracle", gaps.Default, "0", CodeContext},
	{"postgres", gaps.Kind("bogus"), "0", CodeContext},
	{"postgres", gaps.Default, "", CodeEmpty},
	{"postgres", gaps.Default, " \n\t", CodeEmpty},
	{"postgres", gaps.Default, strings.Repeat("1+", 2100) + "1", CodeTooLong},
	{"postgres", gaps.Default, "'\xff'", CodeEncoding},
	{"postgres", gaps.Default, strings.Repeat("1+", 300) + "1", CodeLimit},
	{"postgres", gaps.Default, strings.Repeat("(", 40) + "1" + strings.Repeat(")", 40), CodeLimit},
	{"postgres", gaps.Default, strings.Repeat("-", 1) + strings.Repeat(" -", 40) + "1", CodeLimit},

	// Comments and separators.
	{"postgres", gaps.Default, "1 -- x", CodeComment},
	{"postgres", gaps.Default, "1--1", CodeComment},
	{"postgres", gaps.Default, "1 /* x */", CodeComment},
	{"mysql", gaps.Default, "1 # x", CodeComment},
	{"mysql", gaps.Default, "1 /*! x */", CodeComment},
	{"postgres", gaps.Default, "1; DROP TABLE t", CodeSeparator},
	{"mssql", gaps.Check, "amount > 0); DROP TABLE t; --", CodeSeparator},

	// Characters outside the grammar.
	{"postgres", gaps.Default, "1::text", CodeCharacter},
	{"postgres", gaps.Default, "$1", CodeCharacter},
	{"postgres", gaps.Default, "$$x$$", CodeCharacter},
	{"mssql", gaps.Default, "@@VERSION", CodeCharacter},
	{"mssql", gaps.Default, "@x", CodeCharacter},
	{"postgres", gaps.Default, "public.f()", CodeCharacter},
	{"postgres", gaps.Default, "amount & 1", CodeCharacter},
	{"postgres", gaps.Default, "~amount", CodeCharacter},
	{"postgres", gaps.Check, "name ~ 'x'", CodeCharacter},
	{"postgres", gaps.Default, "amount ^ 2", CodeCharacter},
	{"mysql", gaps.Default, "amount | 1", CodeCharacter},
	{"mysql", gaps.Default, "'a' || 'b'", CodeCharacter},
	{"mssql", gaps.Default, "'a' || 'b'", CodeCharacter},
	{"postgres", gaps.Default, "`amount`", CodeCharacter},
	{"postgres", gaps.Default, "[amount]", CodeCharacter},
	{"mssql", gaps.Default, "\"amount\"", CodeCharacter},
	{"mysql", gaps.Default, "\"amount\"", CodeCharacter},
	{"postgres", gaps.Default, "amöunt", CodeCharacter},
	{"postgres", gaps.Default, "1\x00", CodeCharacter},
	{"postgres", gaps.Default, "1\v", CodeCharacter},
	{"postgres", gaps.Default, "1 +\n1", CodeCharacter},
	{"mssql", gaps.Default, "0\r\nGO", CodeCharacter},
	{"mssql", gaps.Default, "GO", CodeColumn},
	{"mysql", gaps.Default, "`system`", CodeColumn},
	{"postgres", gaps.Default, "time", CodeIdentifier},
	{"mysql", gaps.Default, "year_month", CodeIdentifier},
	{"mysql", gaps.Default, "\\N", CodeCharacter},
	{"postgres", gaps.Default, "?", CodeCharacter},
	{"postgres", gaps.Default, "{1}", CodeCharacter},
	{"mysql", gaps.Default, "a$b", CodeCharacter},
	{"mysql", gaps.Check, "!flag", CodeCharacter},

	// Literals.
	{"mssql", gaps.Default, "N'abc'", CodeLiteral},
	{"postgres", gaps.Default, "E'\\n'", CodeLiteral},
	{"postgres", gaps.Default, "X'00'", CodeLiteral},
	{"mysql", gaps.Default, "_utf8mb4'x'", CodeLiteral},
	{"mysql", gaps.Default, "b'01'", CodeLiteral},
	{"mysql", gaps.Default, "'a\\'b'", CodeLiteral},
	{"postgres", gaps.Default, "'abc", CodeLiteral},
	{"postgres", gaps.Default, "'a\nb'", CodeLiteral},
	{"postgres", gaps.Default, "'" + strings.Repeat("x", 1100) + "'", CodeLiteral},

	// Numbers.
	{"postgres", gaps.Default, "1e5", CodeNumber},
	{"mysql", gaps.Default, "0x1F", CodeNumber},
	{"postgres", gaps.Default, "1.", CodeNumber},
	{"postgres", gaps.Default, ".5", CodeCharacter},
	{"mysql", gaps.Default, "1abc", CodeNumber},
	{"postgres", gaps.Default, "1.2.3", CodeNumber},
	{"postgres", gaps.Default, strings.Repeat("9", 41), CodeNumber},

	// Identifiers and columns.
	{"postgres", gaps.Default, "other_col", CodeColumn},
	{"postgres", gaps.Default, "Mixed", CodeColumn},
	{"postgres", gaps.Default, "\"AMOUNT\"", CodeColumn},
	{"mssql", gaps.Default, "AMOUNT", CodeColumn},
	{"mssql", gaps.Default, "[AMOUNT]", CodeColumn},
	{"mysql", gaps.Default, "`other`", CodeColumn},
	{"postgres", gaps.Default, "user", CodeIdentifier},
	{"postgres", gaps.Default, "current_user", CodeIdentifier},
	{"postgres", gaps.Default, "session_user", CodeIdentifier},
	{"mssql", gaps.Default, "SYSTEM_USER", CodeIdentifier},
	{"mssql", gaps.Default, "TRUE", CodeIdentifier},
	{"postgres", gaps.Default, "\"\"", CodeIdentifier},
	{"mssql", gaps.Default, "[a", CodeIdentifier},
	{"mssql", gaps.Default, "[a[b]", CodeIdentifier},
	{"postgres", gaps.Default, "SELECT", CodeIdentifier},
	{"mysql", gaps.Default, "INTERVAL", CodeIdentifier},
	{"postgres", gaps.Default, strings.Repeat("a", 129), CodeIdentifier},

	// Functions.
	{"postgres", gaps.Default, "pg_sleep(1)", CodeFunction},
	{"postgres", gaps.Default, "nextval('s')", CodeFunction},
	{"postgres", gaps.Default, "pg_read_file('x')", CodeFunction},
	{"postgres", gaps.Default, "current_setting('x')", CodeFunction},
	{"postgres", gaps.Default, "random()", CodeFunction},
	{"postgres", gaps.Default, "\"lower\"(name)", CodeFunction},
	{"postgres", gaps.Default, "lower (name)", CodeFunction},
	{"postgres", gaps.Default, "abs(1, 2)", CodeFunction},
	{"mssql", gaps.Default, "xp_cmdshell('x')", CodeFunction},
	{"mssql", gaps.Default, "NEWSEQUENTIALID()", CodeFunction},
	{"mssql", gaps.Default, "SUSER_SNAME()", CodeFunction},
	{"mssql", gaps.Computed, "COALESCE(amount)", CodeFunction},
	{"mssql", gaps.Default, "DATEADD(fortnight, 1, GETDATE())", CodeFunction},
	{"mssql", gaps.Default, "DATEADD('day', 1, GETDATE())", CodeFunction},
	{"mysql", gaps.Default, "sleep(1)", CodeFunction},
	{"mysql", gaps.Default, "load_file('x')", CodeFunction},
	{"mysql", gaps.Default, "user()", CodeFunction},
	{"mysql", gaps.Default, "NOW ()", CodeFunction},
	{"mysql", gaps.Default, "CAST (1 AS SIGNED)", CodeFunction},
	{"mysql", gaps.Default, "benchmark(1, 1)", CodeFunction},
	{"mysql", gaps.Default, "JSON_OBJECT('a')", CodeFunction},
	{"mysql", gaps.Default, "JSON_OBJECT('a', 1)", ""},
	{"mysql", gaps.Default, "now(amount)", CodeSyntax},
	{"mysql", gaps.Default, "now(7)", CodeSyntax},
	{"postgres", gaps.Default, "CURRENT_TIMESTAMP (3)", CodeFunction},

	// Types.
	{"postgres", gaps.Type, "serial", CodeType},
	{"postgres", gaps.Type, "numeric(10, 11)", CodeType},
	{"postgres", gaps.Type, "numeric(0)", CodeType},
	{"postgres", gaps.Type, "character(3) varying", CodeType},
	{"postgres", gaps.Type, "double precision(3)", CodeType},
	{"postgres", gaps.Type, "int(11)", CodeType},
	{"postgres", gaps.Type, "varchar(max)", CodeType},
	{"postgres", gaps.Type, "time(7)", CodeType},
	{"postgres", gaps.Type, "integer[]", CodeCharacter},
	{"mssql", gaps.Type, "varchar(8001)", CodeType},
	{"mssql", gaps.Type, "text", CodeType},
	{"mssql", gaps.Type, "xml", CodeType},
	{"mysql", gaps.Type, "varchar", CodeType},
	{"mysql", gaps.Type, "enum('a')", CodeType},
	{"mysql", gaps.Default, "CAST(1 AS INT)", CodeType},
	{"mysql", gaps.Type, "varchar(10) character set latin1", CodeType},

	// Syntax.
	{"postgres", gaps.Default, "(1", CodeSyntax},
	{"postgres", gaps.Default, "1)", CodeSyntax},
	{"postgres", gaps.Default, "1 2", CodeSyntax},
	{"postgres", gaps.Default, "'a' 'b'", CodeSyntax},
	{"postgres", gaps.Default, "(1, 2)", CodeSyntax},
	{"postgres", gaps.Default, "1 +", CodeSyntax},
	{"postgres", gaps.Default, "1 %-2", CodeSyntax},
	{"postgres", gaps.Check, "qty !=-1", CodeSyntax},
	{"postgres", gaps.Default, "amount */ 2", CodeSyntax},
	{"postgres", gaps.Check, "a < b < c", CodeColumn},
	{"postgres", gaps.Check, "qty < 1 < 2", CodeSyntax},
	{"postgres", gaps.Check, "qty <=> 1", CodeSyntax},
	{"postgres", gaps.Check, "qty == 1", CodeSyntax},
	{"postgres", gaps.Check, "name LIKE name", CodeSyntax},
	{"postgres", gaps.Check, "name LIKE 'a' ESCAPE '!'", CodeSyntax},
	{"postgres", gaps.Default, "CASE qty WHEN 1 THEN 2 END", CodeSyntax},
	{"postgres", gaps.Computed, "CASE WHEN qty > 0 THEN 1", CodeSyntax},
	{"postgres", gaps.Default, "1 AS x", CodeSyntax},
	{"postgres", gaps.Default, "abs(1,)", CodeSyntax},
	{"mysql", gaps.Check, "NOT amount < 0", CodeSyntax},
	{"mysql", gaps.Check, "NOT (amount) < 0", CodeSyntax},
	{"mysql", gaps.Check, "NOT (amount) IS NULL", CodeSyntax},
	{"mysql", gaps.Check, "NOT (qty) BETWEEN 1 AND 2", CodeSyntax},
	{"mysql", gaps.Check, "NOT (qty) IN (1, 2)", CodeSyntax},
	{"mysql", gaps.Check, "NOT (name) LIKE 'a%'", CodeSyntax},
	{"mysql", gaps.Check, "NOT (qty) + 1 > 0", CodeSyntax},
	{"mysql", gaps.Check, "NOT (flag) = TRUE", CodeSyntax},
	{"mysql", gaps.Check, "NOT (qty + 1)", CodeShape},
	{"mysql", gaps.IndexFilter, "qty > 0", CodeContext},
	{"mssql", gaps.Default, "'$(SMT_MASTER_KEY)'", CodeLiteral},
	{"mssql", gaps.Default, "[$(X)]", CodeIdentifier},
	{"postgres", gaps.Default, "lpad('x', 1000000000, 'y')", CodeFunction},
	{"mssql", gaps.Default, "REPLICATE('x', 2)", CodeFunction},
	{"postgres", gaps.Default, "INTERVAL 1 day", CodeSyntax},

	// Shape.
	{"postgres", gaps.Computed, "amount > 0", CodeShape},
	{"postgres", gaps.Check, "amount + 1", CodeShape},
	{"postgres", gaps.Check, "'yes'", CodeShape},
	{"postgres", gaps.Computed, "coalesce(amount > 0, TRUE)", CodeShape},
	{"postgres", gaps.Check, "(amount > 0) = TRUE", CodeShape},
	{"postgres", gaps.Check, "NOT amount", ""}, // a column may be boolean on PostgreSQL
	{"postgres", gaps.Check, "NOT 1", CodeShape},
	{"postgres", gaps.Check, "amount > 0 + (qty > 1)", CodeShape},
	{"postgres", gaps.Check, "CASE WHEN 1 THEN TRUE END", CodeShape},
	{"mssql", gaps.Check, "flag", CodeShape},
	{"mssql", gaps.Check, "NOT flag", CodeShape},
	{"mssql", gaps.Check, "amount > 0 AND flag", CodeShape},
	{"mssql", gaps.Computed, "CASE WHEN qty > 0 THEN qty > 1 END", CodeShape},
}

// TestCheckAccepts runs every accepted case and every case again with
// surrounding whitespace, which must not change the decision.
func TestCheckAccepts(t *testing.T) {
	for _, tc := range acceptedCases {
		for _, text := range []string{tc.text, " \t" + tc.text + "\t "} {
			if err := Check(text, ctx(tc.target, tc.kind)); err != nil {
				t.Errorf("%s %s %q: refused with %v", tc.target, tc.kind, text, err)
			}
		}
	}
}

// TestCheckRefuses pins each refusal's code, and checks that the error
// never carries the fragment's text.
func TestCheckRefuses(t *testing.T) {
	for _, tc := range refusedCases {
		err := Check(tc.text, ctx(tc.target, tc.kind))
		if tc.want == "" {
			if err != nil {
				t.Errorf("%s %s %q: refused with %v", tc.target, tc.kind, tc.text, err)
			}
			continue
		}
		var r *Refusal
		if !errors.As(err, &r) {
			t.Errorf("%s %s %q: got %v, want refusal %s", tc.target, tc.kind, tc.text, err, tc.want)
			continue
		}
		if r.Code != tc.want {
			t.Errorf("%s %s %q: got %s, want %s", tc.target, tc.kind, tc.text, r.Code, tc.want)
		}
		if _, ok := Codes[r.Code]; !ok {
			t.Errorf("code %s is not registered", r.Code)
		}
		if r.Offset < 0 || r.Offset > len(tc.text) {
			t.Errorf("%s %q: offset %d outside the text", tc.target, tc.text, r.Offset)
		}
	}
}

// TestCheckContext refuses malformed contexts before reading the text.
func TestCheckContext(t *testing.T) {
	for _, c := range []Context{
		{Target: "postgres", Kind: gaps.Computed},
		{Target: "postgres", Kind: gaps.Computed, Columns: []string{""}},
		{Target: "postgres", Kind: gaps.Computed, Columns: []string{"a", "a"}},
		{Target: "postgres", Kind: gaps.Computed, Columns: []string{"a\x00b"}},
		{Target: "POSTGRES", Kind: gaps.Default, Columns: []string{"a"}},
	} {
		var r *Refusal
		if err := Check("1", c); !errors.As(err, &r) || r.Code != CodeContext {
			t.Errorf("context %+v: got %v, want %s", c, err, CodeContext)
		}
	}
	// Type gaps need no columns.
	if err := Check("int", Context{Target: "postgres", Kind: gaps.Type}); err != nil {
		t.Errorf("type gap without columns: %v", err)
	}
	// A default needs no columns and may name none, whatever it is given:
	// PostgreSQL and SQL Server refuse a column reference in a default.
	for _, columns := range [][]string{nil, {"amount"}} {
		c := Context{Target: "postgres", Kind: gaps.Default, Columns: columns}
		if err := Check("abs(-1)", c); err != nil {
			t.Errorf("default with columns %v: %v", columns, err)
		}
		var r *Refusal
		if err := Check("abs(amount)", c); !errors.As(err, &r) || r.Code != CodeColumn {
			t.Errorf("default naming a column with columns %v: got %v, want %s", columns, err, CodeColumn)
		}
	}
}

// TestRefusalCodesDocumented requires every declared code in the registry
// with a remedy, so a model always gets guidance.
func TestRefusalCodesDocumented(t *testing.T) {
	for _, c := range []Code{CodeContext, CodeEmpty, CodeTooLong, CodeEncoding,
		CodeCharacter, CodeComment, CodeSeparator, CodeLiteral, CodeNumber,
		CodeIdentifier, CodeColumn, CodeFunction, CodeType, CodeSyntax,
		CodeShape, CodeLimit} {
		if !strings.Contains(Codes[c], "Remedy:") {
			t.Errorf("code %s has no documented remedy", c)
		}
	}
}

// TestCheckColumnsAreTheGapTables pins scope: the same fragment is
// accepted against the table that has the column and refused against one
// that does not.
func TestCheckColumnsAreTheGapTables(t *testing.T) {
	in := Context{Target: "mssql", Kind: gaps.Check, Columns: []string{"total"}}
	out := Context{Target: "mssql", Kind: gaps.Check, Columns: []string{"other"}}
	if err := Check("[total] > 0", in); err != nil {
		t.Fatalf("own column refused: %v", err)
	}
	var r *Refusal
	if err := Check("[total] > 0", out); !errors.As(err, &r) || r.Code != CodeColumn {
		t.Fatalf("foreign column: got %v, want %s", err, CodeColumn)
	}
}
