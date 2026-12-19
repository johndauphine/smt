package expr

import "testing"

// TestClosed pins which parsed expressions stay inside the IR grammar. The
// injection case is the one an independent review found reaching the legacy
// string-rewrite fallback: it must not be closed.
func TestClosed(t *testing.T) {
	for _, tt := range []struct {
		name, check, dialect string
		want                 bool
	}{
		{"comparison", "rank_no > 0", "postgres", true},
		{"conjunction", "(a >= 0) AND (b <= 10)", "mssql", true},
		{"in list", "status IN ('a', 'b')", "mysql", true},
		{"null test", "note IS NOT NULL", "postgres", true},
		{"known function", "lower(code) = 'x'", "postgres", true},
		{"statement injection", "a > 0); DROP TABLE victim; --", "postgres", false},
		{"unknown function", "check_fn(a) = 1", "mssql", false},
		{"schema-qualified function", "my_schema.check_fn(a) = 1", "mssql", false},
		{"unparsed text", "a @@@ b", "postgres", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := Closed(ParseCheck(tt.check, tt.dialect)); got != tt.want {
				t.Fatalf("Closed(%q) = %t, want %t", tt.check, got, tt.want)
			}
		})
	}
	if !Closed(nil) {
		t.Fatal("a missing expression must be closed")
	}
}
