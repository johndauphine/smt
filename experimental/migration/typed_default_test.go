package migration

import (
	"strings"
	"testing"

	"github.com/johndauphine/smt/internal/ddl"
	"github.com/johndauphine/smt/internal/driver"
)

// TestTypedDefaultClasses pins which typed defaults SMT renders itself, in
// each engine's catalog spelling, and their engine-neutral labels.
func TestTypedDefaultClasses(t *testing.T) {
	neutral := typedShape{kind: Text, length: 20, neutral: true}
	stamp := typedShape{kind: LocalTimestamp, timeScale: 6}
	date := typedShape{kind: Date}
	clock := typedShape{kind: Time, timeScale: 0}
	cases := []struct {
		engine, raw string
		shape       typedShape
		label       string // empty: refused
	}{
		{"postgres", "'pending'::character varying", neutral, "text:pending"},
		{"mssql", "('pending')", neutral, "text:pending"},
		{"mysql", "'pending'", neutral, "text:pending"},
		{"postgres", "'Pending'::character varying", neutral, ""},
		{"mysql", "'it''s'", neutral, ""},
		{"postgres", "now()", stamp, "clock:now"},
		{"postgres", "CURRENT_TIMESTAMP", stamp, "clock:now"},
		{"mssql", "(getdate())", stamp, "clock:now"},
		{"mssql", "(sysutcdatetime())", stamp, "clock:utc"},
		{"mysql", "CURRENT_TIMESTAMP(6)", stamp, "clock:now"},
		{"postgres", "CURRENT_DATE", date, "clock:date"},
		{"mssql", "(CONVERT([date],getdate()))", date, "clock:date"},
		{"mysql", "curdate()", date, "clock:date"},
		{"postgres", "'2024-02-29'::date", date, "date:2024-02-29"},
		{"mssql", "('2024-02-29')", date, "date:2024-02-29"},
		{"postgres", "'2000-01-01 12:00:00.5'::timestamp without time zone", stamp, "local_timestamp:2000-01-01T12:00:00.5"},
		{"mysql", "'2000-01-01 12:00:00'", stamp, "local_timestamp:2000-01-01T12:00:00"},
		{"postgres", "'12:00:00.5'::time without time zone", clock, ""}, // beyond the column's precision
		{"postgres", "now()", date, ""},                                 // clock class must match the column
		{"postgres", "CURRENT_DATE", stamp, ""},
		{"postgres", "gen_random_uuid()", neutral, ""},
		{"postgres", "NULL::character varying", neutral, ""},
		{"mysql", "pending", neutral, ""}, // an unquoted word is not a literal
		// The UTC date or time stays a gap: its label would read like the
		// local one (review finding B1).
		{"mssql", "(CONVERT([date],getutcdate()))", date, ""},
		{"mssql", "(CONVERT([time],getutcdate()))", clock, ""},
		{"postgres", "((now() AT TIME ZONE 'utc'))::date", date, ""},
		{"mysql", "cast(utc_timestamp() as date)", date, ""},
		{"mysql", "utc_date()", date, ""},
		// Catalog read-backs from the lab engines (PostgreSQL 16, MySQL 8.4,
		// SQL Server 2022) of the defaults typedDefaultSQL renders.
		{"postgres", "(CURRENT_TIMESTAMP AT TIME ZONE 'UTC'::text)", stamp, "clock:utc"},
		{"postgres", "CURRENT_TIME", clock, "clock:time"},
		{"mysql", "utc_timestamp(3)", stamp, "clock:utc"},
		{"mysql", "curtime()", clock, "clock:time"},
		{"mysql", "'2000-01-01 12:00:00.500000'", stamp, "local_timestamp:2000-01-01T12:00:00.5"},
		{"mssql", "(sysdatetime())", stamp, "clock:now"},
		{"mssql", "(CONVERT([time],getdate()))", clock, "clock:time"},
		{"mssql", "('2000-01-01 12:00:00.5')", stamp, "local_timestamp:2000-01-01T12:00:00.5"},
	}
	for _, c := range cases {
		class, ok := typedDefault(c.engine, c.shape, c.raw)
		if ok != (c.label != "") || ok && class.label != c.label {
			t.Errorf("%s %q on %s: got %q %v, want %q", c.engine, c.raw, c.shape.kind, class.label, ok, c.label)
		}
	}
}

// TestTypedDefaultRoundTrip renders each admitted default in every engine's
// dialect and reads it back, as the target catalog would report it: the
// label must survive, so cross-engine comparison matches.
func TestTypedDefaultRoundTrip(t *testing.T) {
	shapes := map[string]typedShape{
		"'pending'::character varying": {kind: Text, length: 20, neutral: true},
		"now()":                        {kind: LocalTimestamp, timeScale: 6},
		"(now() AT TIME ZONE 'utc')":   {kind: LocalTimestamp, timeScale: 3},
		"CURRENT_DATE":                 {kind: Date},
		"LOCALTIME":                    {kind: Time, timeScale: 0},
		"'2024-02-29'::date":           {kind: Date},
		"'2000-01-01 12:00:00.5'::timestamp without time zone": {kind: LocalTimestamp, timeScale: 6},
	}
	for raw, shape := range shapes {
		source, ok := typedDefault("postgres", shape, raw)
		if !ok {
			t.Fatalf("source default %q refused", raw)
		}
		for _, engine := range []string{"postgres", "mssql", "mysql"} {
			sql, err := typedDefaultSQL(engine, shape, source)
			if err != nil {
				t.Fatalf("%s render of %q: %v", engine, raw, err)
			}
			back, ok := typedDefault(engine, shape, sql)
			if !ok || back.label != source.label || back.clock != source.clock {
				t.Errorf("%s: %q rendered %q read back as %q %v, want %q", engine, raw, sql, back.label, ok, source.label)
			}
		}
	}
}

// TestTypedDefaultAdmission pins the catalog side: an admitted typed default
// leaves no finding, reaches the deterministic program and the source copy,
// masks clock columns, and is a whole-script gap.
func TestTypedDefaultAdmission(t *testing.T) {
	for _, engine := range []string{"postgres", "mssql", "mysql"} {
		c := neutralCommerce(engine, "source")
		col := &c.Tables[0].ColumnFacts[2]
		col.HasDefault = true
		col.Default = map[string]string{"postgres": "'pending'::character varying", "mssql": "('pending')", "mysql": "'pending'"}[engine]
		stamp := &c.Tables[3].ColumnFacts[3]
		stamp.HasDefault = true
		stamp.Default = map[string]string{"postgres": "now()", "mssql": "(getdate())", "mysql": "CURRENT_TIMESTAMP(6)"}[engine]
		c.Description = describeCatalog(c)
		if gaps := assessFacts(c); len(gaps) != 0 {
			t.Fatalf("%s: admitted typed defaults reported %v", engine, gaps)
		}
		if _, err := hybridAdmission(c); err != nil {
			t.Fatalf("%s: hybrid admission refused typed defaults: %v", engine, err)
		}
		if gaps := typedDefaultGaps(c); len(gaps) != 2 {
			t.Fatalf("%s: whole-script gaps %v", engine, gaps)
		}
		if !columnClockDefault(engine, *stamp) || columnClockDefault(engine, *col) {
			t.Fatalf("%s: clock default not recognized", engine)
		}
		program, err := programColumn(engine, *col, false)
		if err != nil || !program.HasDefault || program.DefaultExpression != col.Default {
			t.Fatalf("%s: program column %+v %v", engine, program, err)
		}
		profile := c.Profile
		profile.Namespace = ""
		names, err := FreezeNames(c, profile, nil)
		if err != nil {
			t.Fatal(err)
		}
		statements, _, err := renderSourceStatements(c, names, true)
		if err != nil {
			t.Fatalf("%s: source copy: %v", engine, err)
		}
		var sql strings.Builder
		for _, s := range statements {
			sql.WriteString(s.sql)
		}
		if !strings.Contains(strings.ToLower(sql.String()), "default 'pending'") {
			t.Errorf("%s: source copy lacks the literal default:\n%s", engine, sql.String())
		}
		// An unadmitted typed default stays a finding.
		col.Default = map[string]string{"postgres": "'Pending'::character varying", "mssql": "('Pending')", "mysql": "'Pending'"}[engine]
		c.Description = describeCatalog(c)
		found := false
		for _, g := range assessFacts(c) {
			found = found || g.Reason == "typed_default_or_identity_requires_adapter"
		}
		if !found {
			t.Errorf("%s: literal outside the neutral alphabet admitted", engine)
		}
	}
}

// TestTypedDefaultRendererRoundTrip follows the path the target actually
// takes: the program column goes through the deterministic renderer for
// every source and target pair, and the rendered default must classify on
// the target with the source's label (review finding S3).
func TestTypedDefaultRendererRoundTrip(t *testing.T) {
	stamp := typedShape{kind: LocalTimestamp, timeScale: 6}
	date := typedShape{kind: Date}
	cases := []struct {
		source, raw string
		shape       typedShape
	}{
		{"postgres", "'pending'::character varying", typedShape{kind: Text, length: 20, neutral: true, native: "character varying"}},
		{"postgres", "now()", stamp},
		{"postgres", "(now() AT TIME ZONE 'utc')", stamp},
		{"postgres", "CURRENT_DATE", date},
		{"postgres", "LOCALTIME", typedShape{kind: Time, timeScale: 0}},
		{"postgres", "'2000-01-01 12:00:00.5'::timestamp without time zone", stamp},
		{"mssql", "(getdate())", stamp},
		{"mssql", "(sysutcdatetime())", stamp},
		{"mssql", "(CONVERT([date],getdate()))", date},
		{"mssql", "('2024-02-29')", date},
		{"mysql", "CURRENT_TIMESTAMP(6)", stamp},
		{"mysql", "utc_timestamp(6)", stamp},
		{"mysql", "curdate()", date},
		{"mysql", "'2000-01-01 12:00:00'", stamp},
	}
	for _, c := range cases {
		source, ok := typedDefault(c.source, c.shape, c.raw)
		if !ok {
			t.Fatalf("%s default %q refused", c.source, c.raw)
		}
		col, err := programTypedColumn(c.source, c.shape, driver.Column{Name: "c", HasDefault: true, DefaultExpression: c.raw})
		if err != nil {
			t.Fatalf("%s %q: program column: %v", c.source, c.raw, err)
		}
		for _, target := range []string{"postgres", "mssql", "mysql"} {
			renderer, err := ddl.NewRenderer(target, "", "fail")
			if err != nil {
				t.Fatal(err)
			}
			sql, err := renderer.WithSource(c.source).WithStrictExpressions().ColumnDefault(col)
			if err != nil {
				t.Fatalf("%s->%s %q: render: %v", c.source, target, c.raw, err)
			}
			back, ok := typedDefault(target, c.shape, sql)
			if !ok || back.label != source.label {
				t.Errorf("%s->%s: %q rendered %q read back as %q %v, want %q", c.source, target, c.raw, sql, back.label, ok, source.label)
			}
		}
	}
}
