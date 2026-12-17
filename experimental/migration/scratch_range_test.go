package migration

import (
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	gomssql "github.com/microsoft/go-mssqldb"
)

func TestRangeAttributionRequiresUniqueNativeReproduction(t *testing.T) {
	for _, engine := range []string{"mssql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			catalog := matrixCatalog(engine, "example", true)
			names, err := FreezeNames(catalog, catalog.Profile, nil)
			if err != nil {
				t.Fatal(err)
			}
			s := nativeScratchSession{readbackCatalog: catalog, names: names}
			var original error = gomssql.Error{Number: 8115}
			placeholder := "@p1"
			if engine == "postgres" {
				original = &pgconn.PgError{Code: "22003"}
				placeholder = "CAST($1 AS BIGINT)"
			}
			native, ok := classifyScratchError(engine, original)
			if !ok || native.category != RejectRange {
				t.Fatal("missing range category")
			}
			ref := Value{Kind: Reference, From: "route", Column: "routeid"}
			action := Action{Op: Update, Table: "stop", Values: map[string]Value{"cost": {Kind: Number, Text: "999999.995"}},
				Where: map[string]Value{"routeid": ref}}
			run := func(probe func(string, ...any) error) (*Reason, error) {
				return s.rangeReason([]Action{action}, []Parameter{{Value: ref, Producer: 1}}, []any{int64(41)}, native, probe)
			}
			got, err := run(func(q string, args ...any) error {
				if q == "SELECT CAST(999999.995 AS DECIMAL(8,2))" && len(args) == 0 {
					return original
				}
				if q != "SELECT CAST("+placeholder+" AS BIGINT)" || len(args) != 1 || args[0] != int64(41) {
					t.Fatalf("probe did not preserve literal or reference %q %v", q, args)
				}
				return nil
			})
			if err != nil || got == nil || *got != (Reason{RejectRange, "stop", "cost"}) {
				t.Fatalf("unconfirmed range: %+v %v", got, err)
			}
			for _, probe := range []func(string, ...any) error{
				func(string, ...any) error { return nil },
				func(string, ...any) error { return original },
				func(q string, _ ...any) error {
					if strings.Contains(q, "BIGINT") {
						return original
					}
					return nil
				},
			} {
				if got, err := run(probe); err != nil || got != nil {
					t.Fatal("ambiguous or predicate overflow was scored")
				}
			}
			if got, err := run(func(string, ...any) error { return errors.New("private driver error") }); err == nil || got != nil || strings.Contains(err.Error(), "private") {
				t.Fatal("probe failure was scored or leaked")
			}
			action.Values["routeactive"] = Value{Kind: Number, Text: "32768"}
			got, err = run(func(q string, _ ...any) error {
				if strings.Contains(q, "BIGINT") {
					return nil
				}
				return original
			})
			if err != nil || got != nil {
				t.Fatal("two overflowing assignments were attributed")
			}
			action.Values = map[string]Value{"cost": {Kind: Number, Text: "1); DELETE"}}
			got, err = run(func(string, ...any) error { t.Fatal("unchecked expression reached probe"); return nil })
			if err != nil || got != nil {
				t.Fatal("invalid number scored")
			}
		})
	}
}

func TestMixedRangeChecksOnlyNumericAssignments(t *testing.T) {
	for _, engine := range []string{"postgres", "mssql"} {
		t.Run(engine, func(t *testing.T) {
			c := commerceCatalog(engine, "lab")
			names, err := FreezeNames(c, c.Profile, nil)
			if err != nil {
				t.Fatal(err)
			}
			s := nativeScratchSession{readbackCatalog: c, names: names}
			var overflow error = &pgconn.PgError{Code: "22003"}
			if engine == "mssql" {
				overflow = gomssql.Error{Number: 8115}
			}
			rejection, ok := classifyScratchError(engine, overflow)
			if !ok {
				t.Fatal("unrecognized overflow")
			}
			text := Value{Kind: Text, Text: "café"}
			step := Action{Op: Insert, Table: "customers", Values: map[string]Value{
				"credit_limit": {Kind: Number, Text: "10000000000000.00"},
				"display_name": text,
			}}
			got, err := s.rangeReason([]Action{step}, []Parameter{{Value: text}}, []any{text.Text}, rejection, func(q string, args ...any) error {
				if q != "SELECT CAST(10000000000000.00 AS DECIMAL(15,2))" || len(args) != 0 {
					t.Fatalf("unexpected numeric probe %q", q)
				}
				return overflow
			})
			if err != nil || got == nil || *got != (Reason{RejectRange, "customers", "credit_limit"}) {
				t.Fatalf("missing mixed range evidence: %+v / %v", got, err)
			}
		})
	}
}

func TestSQLServerSmallintRangeAttribution(t *testing.T) {
	catalog := matrixCatalog("mssql", "example", true)
	names, err := FreezeNames(catalog, catalog.Profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := nativeScratchSession{readbackCatalog: catalog, names: names}
	overflow := gomssql.Error{Number: 220}
	native, ok := classifyScratchError("mssql", overflow)
	if !ok || native.category != RejectRange || native.code != "220" {
		t.Fatal("SQL Server 220 missing")
	}
	a := Action{Op: Insert, Table: "route", Values: map[string]Value{"isactive": {Kind: Number, Text: "32768"}}}
	for _, tc := range []struct {
		steps    []Action
		err      error
		verified bool
	}{
		{[]Action{a}, overflow, true},
		{[]Action{a}, gomssql.Error{Number: 8115}, false},
		{[]Action{{Op: Insert, Table: "route"}, a}, overflow, false},
	} {
		r, err := s.rangeReason(tc.steps, nil, nil, native, func(q string, _ ...any) error {
			if q != "SELECT CAST(32768 AS SMALLINT)" {
				t.Fatal(q)
			}
			return tc.err
		})
		if err != nil || (r != nil) != tc.verified || r != nil && *r != (Reason{RejectRange, "route", "isactive"}) {
			t.Fatalf("range attribution %+v, %v", r, err)
		}
	}
}
