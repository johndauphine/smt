package gaps

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/johndauphine/smt/internal/driver"
)

func newSites(t *testing.T, fills map[string]string) *Sites {
	t.Helper()
	s, err := NewSites(fills)
	if err != nil {
		t.Fatalf("NewSites: %v", err)
	}
	return s
}

func TestSiteIDIsStableAndDistinct(t *testing.T) {
	id := SiteID(Default, "orders", "status")
	if id != SiteID(Default, "orders", "status") {
		t.Fatal("SiteID is not stable")
	}
	if !strings.HasPrefix(id, "default_") || len(id) != len("default_")+24 {
		t.Errorf("SiteID = %q, want default_ and 24 hex digits", id)
	}
	// The separator keeps table and site boundaries apart.
	others := []string{SiteID(Check, "orders", "status"), SiteID(Default, "order", "sstatus"), SiteID(Default, "orders", "Status")}
	for _, other := range others {
		if other == id {
			t.Errorf("SiteID collision: %s", other)
		}
	}
}

func TestResolveReturnsFillOrPlaceholder(t *testing.T) {
	filled := SiteID(Default, "orders", "status")
	s := newSites(t, map[string]string{filled: "'open'"})
	got, err := s.Resolve(Gap{Kind: Default, Table: "orders", Column: "status", SourceExpr: "x"})
	if err != nil || got != "'open'" {
		t.Fatalf("filled gap: %q, %v", got, err)
	}
	got, err = s.Resolve(Gap{Kind: Check, Table: "orders", Object: "ck_qty", SourceExpr: "y"})
	if err != nil || got != s.Placeholder(SiteID(Check, "orders", "ck_qty")) {
		t.Fatalf("unfilled gap: %q, %v", got, err)
	}
	if unfilled := s.Unfilled(); len(unfilled) != 1 || unfilled[0].Kind != Check {
		t.Errorf("Unfilled() = %+v", unfilled)
	}
	if unused := s.Unused(); len(unused) != 0 {
		t.Errorf("Unused() = %v", unused)
	}
}

func TestResolveDedupesAndRefusesConflicts(t *testing.T) {
	s := newSites(t, nil)
	g := Gap{Kind: Default, Table: "orders", Column: "status", SourceExpr: "x", Reason: "r"}
	first, err := s.Resolve(g)
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Resolve(g)
	if err != nil || second != first || len(s.Gaps()) != 1 {
		t.Fatalf("identical gap twice: %q, %v, %d gaps", second, err, len(s.Gaps()))
	}
	g.SourceExpr = "different"
	if _, err := s.Resolve(g); err == nil {
		t.Error("conflicting gap under the same ID accepted")
	}
}

func TestResolveRefusesIncompleteGaps(t *testing.T) {
	s := newSites(t, nil)
	for _, g := range []Gap{
		{Kind: "bogus", Table: "t", Column: "c"},
		{Kind: Default, Column: "c"},
		{Kind: Default, Table: "t"},
	} {
		if _, err := s.Resolve(g); err == nil {
			t.Errorf("incomplete gap %+v accepted", g)
		}
	}
}

func TestPlaceholdersAreUnforgeable(t *testing.T) {
	a, b := newSites(t, nil), newSites(t, nil)
	id := SiteID(Type, "t", "c")
	if a.Placeholder(id) == b.Placeholder(id) {
		t.Fatal("two Sites share a placeholder nonce")
	}
	if _, err := NewSites(map[string]string{id: "  "}); err == nil {
		t.Error("empty fill accepted")
	}
	// A skeleton holding a placeholder for no recorded gap cannot compose:
	// source text cannot plant one, but Compose checks anyway.
	if _, err := a.Compose("x "+a.Placeholder(id), nil); err == nil {
		t.Error("compose accepted a placeholder for an unrecorded gap")
	}
}

func TestComposeNeedsEveryFillOnce(t *testing.T) {
	s := newSites(t, nil)
	p, _ := s.Resolve(Gap{Kind: Default, Table: "t", Column: "c", SourceExpr: "x"})
	id := SiteID(Default, "t", "c")
	if got, err := s.Compose("DEFAULT ("+p+")", map[string]string{id: "1"}); err != nil || got != "DEFAULT (1)" {
		t.Errorf("compose: %q, %v", got, err)
	}
	if _, err := s.Compose("DEFAULT ("+p+")", nil); err == nil {
		t.Error("compose without a fill accepted")
	}
	if _, err := s.Compose(p+p, map[string]string{id: "1"}); err == nil {
		t.Error("compose with a doubled placeholder accepted")
	}
}

func TestGapsAreOrderedByTableKindAndSite(t *testing.T) {
	s := newSites(t, nil)
	for _, g := range []Gap{
		{Kind: Type, Table: "b", Column: "a"},
		{Kind: Check, Table: "a", Object: "z"},
		{Kind: Default, Table: "a", Column: "y"},
		{Kind: Default, Table: "a", Column: "x"},
	} {
		if _, err := s.Resolve(g); err != nil {
			t.Fatal(err)
		}
	}
	var order []string
	for _, g := range s.Gaps() {
		order = append(order, g.Table+"/"+string(g.Kind)+"/"+g.Site())
	}
	if got := strings.Join(order, " "); got != "a/default/x a/default/y a/check/z b/type/a" {
		t.Errorf("order = %s", got)
	}
}

func TestResolveIsSafeConcurrently(t *testing.T) {
	s := newSites(t, nil)
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = s.Resolve(Gap{Kind: Default, Table: "t", Column: fmt.Sprintf("c%d", i%8)})
		}()
	}
	wg.Wait()
	if n := len(s.Gaps()); n != 8 {
		t.Errorf("recorded %d gaps, want 8", n)
	}
}

func TestMentionedScansIdentifiersOutsideLiterals(t *testing.T) {
	table := []driver.Column{
		{Name: "qty", DataType: "int"},
		{Name: "Unit Price", DataType: "decimal", Precision: 10, Scale: 2},
		{Name: "note", DataType: "nvarchar", MaxLength: -1},
		{Name: "code", DataType: "char", MaxLength: 3},
	}
	expr := "[Unit Price] * QTY + len('note') + `x`"
	got := Mentioned(expr, table)
	want := []ColumnRef{{Name: "qty", SourceType: "int"}, {Name: "Unit Price", SourceType: "decimal(10,2)"}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("Mentioned(%q) = %+v, want %+v", expr, got, want)
	}
	if got := Mentioned(`"code" = 'it''s note'`, table); len(got) != 1 || got[0].Name != "code" {
		t.Errorf("quoted identifier and escaped literal: %+v", got)
	}
	involved := Involving(table[2], "upper(note) + qty", table)
	if len(involved) != 2 || involved[0].Name != "note" || involved[0].SourceType != "nvarchar(max)" || involved[1].Name != "qty" {
		t.Errorf("Involving = %+v", involved)
	}
}

func TestSourceTypeDescribesTheColumn(t *testing.T) {
	p := 3
	cases := map[string]driver.Column{
		"varchar(20)":   {DataType: "varchar", MaxLength: 20},
		"nvarchar(max)": {DataType: "nvarchar", MaxLength: -1},
		"decimal(18,4)": {DataType: "decimal", Precision: 18, Scale: 4},
		"datetime2(3)":  {DataType: "datetime2", DatetimePrecision: &p},
		"int unsigned":  {DataType: "int", IsUnsigned: true},
		"enum 'a'|'b'":  {DataType: "enum", EnumValues: []string{"'a'", "'b'"}},
		"hierarchyid":   {DataType: "hierarchyid"},
	}
	for want, col := range cases {
		if got := SourceType(col); got != want {
			t.Errorf("SourceType(%+v) = %q, want %q", col, got, want)
		}
	}
}

func TestUnknownTypeErrorKeepsTextAndUnwraps(t *testing.T) {
	cause := errors.New("unknown type")
	err := NewUnknownTypeError("frob", cause)
	if err.Error() != `unsupported source type "frob"` || !errors.Is(err, cause) {
		t.Errorf("error = %v", err)
	}
}

func TestScopesCommitOnlyOnSuccess(t *testing.T) {
	id := SiteID(Default, "t", "c")
	root := newSites(t, map[string]string{id: "1"})
	dropped := root.Begin()
	if _, err := dropped.Resolve(Gap{Kind: Check, Table: "t", Object: "k"}); err != nil {
		t.Fatal(err)
	}
	kept := root.Begin()
	fill, err := kept.Resolve(Gap{Kind: Default, Table: "t", Column: "c"})
	if err != nil || fill != "1" {
		t.Fatalf("scope resolve: %q, %v", fill, err)
	}
	if kept.Placeholder(id) != root.Placeholder(id) {
		t.Error("scope does not share the root's placeholders")
	}
	if err := kept.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := root.Gaps(); len(got) != 1 || got[0].Kind != Default {
		t.Errorf("root gaps = %+v, want only the committed default", got)
	}
	if unused := root.Unused(); len(unused) != 0 {
		t.Errorf("committed fill reported unused: %v", unused)
	}
	if err := root.Commit(); err == nil {
		t.Error("commit of the root accepted")
	}

	// A scope sees committed gaps, and a conflict fails at resolve or commit.
	conflict := root.Begin()
	if _, err := conflict.Resolve(Gap{Kind: Default, Table: "t", Column: "c", SourceExpr: "other"}); err == nil ||
		!strings.Contains(err.Error(), "t.c") || !strings.Contains(err.Error(), "source expression") {
		t.Errorf("conflict with a committed gap: %v", err)
	}
	a, b := root.Begin(), root.Begin()
	_, _ = a.Resolve(Gap{Kind: Type, Table: "t", Column: "x", SourceExpr: "p"})
	_, _ = b.Resolve(Gap{Kind: Type, Table: "t", Column: "x", SourceExpr: "q"})
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(); err == nil {
		t.Error("conflicting commit accepted")
	}
}

func TestSourceTypeKeepsPrecisionOnly(t *testing.T) {
	for want, col := range map[string]driver.Column{
		"decimal(10)": {DataType: "decimal", Precision: 10},
		"float(53)":   {DataType: "float", Precision: 53},
		"bigint":      {DataType: "bigint", Precision: 19},
	} {
		if got := SourceType(col); got != want {
			t.Errorf("SourceType(%+v) = %q, want %q", col, got, want)
		}
	}
}

func TestMentionedKeepsUnterminatedIdentifier(t *testing.T) {
	table := []driver.Column{{Name: "abc", DataType: "int"}}
	if got := Mentioned("[abc", table); len(got) != 1 {
		t.Errorf("unterminated bracket identifier not seen: %+v", got)
	}
}

func TestCommittedScopesRefuseFurtherUse(t *testing.T) {
	root := newSites(t, nil)
	outer := root.Begin()
	inner := outer.Begin()
	if err := outer.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := outer.Commit(); err == nil {
		t.Error("second commit accepted")
	}
	if _, err := outer.Resolve(Gap{Kind: Default, Table: "t", Column: "c"}); err == nil {
		t.Error("resolve in a committed scope accepted")
	}
	if _, err := inner.Resolve(Gap{Kind: Default, Table: "t", Column: "c"}); err != nil {
		t.Fatal(err)
	}
	if err := inner.Commit(); err == nil {
		t.Error("commit into a committed scope accepted")
	}
}

// Concurrent conflicting resolves on one Sites: at most one may succeed.
func TestConcurrentConflictingResolvesOnOneSites(t *testing.T) {
	for range 200 {
		s := newSites(t, nil)
		var wg sync.WaitGroup
		var mu sync.Mutex
		ok := 0
		for _, expr := range []string{"a", "b"} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := s.Resolve(Gap{Kind: Default, Table: "t", Column: "c", SourceExpr: expr}); err == nil {
					mu.Lock()
					ok++
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		if ok != 1 {
			t.Fatalf("%d conflicting resolves succeeded, want 1", ok)
		}
	}
}
