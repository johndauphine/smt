package migration

// Hermetic tests for the MySQL identity rule that deterministic programs use
// around every statement (mysqlIdentityDelta).

import (
	"maps"
	"testing"
)

func TestMySQLIdentityDelta(t *testing.T) {
	base := map[string]string{"orders": "10", "customers": "11"}
	seen := map[string]bool{"10": true, "11": true, "99": true, "7": true}
	with := func(edits map[string]string) map[string]string {
		out := maps.Clone(base)
		for k, v := range edits {
			if v == "" {
				delete(out, k)
			} else {
				out[k] = v
			}
		}
		return out
	}
	cases := []struct {
		name              string
		observed          map[string]string
		table             string
		creates, rejected bool
		want              map[string]string // nil means the rule refuses
	}{
		{"create gets a fresh identity", with(map[string]string{"items": "12"}), "items", true, false, with(map[string]string{"items": "12"})},
		{"rejected create leaves nothing", base, "items", true, true, base},
		{"rejected create leaves a table", with(map[string]string{"items": "12"}), "items", true, true, nil},
		{"create reuses a seen identity", with(map[string]string{"items": "99"}), "items", true, false, nil},
		{"create with no table", base, "items", true, false, nil},
		{"create of an existing lease table", base, "orders", true, false, nil},
		{"alter keeps its identity", base, "orders", false, false, base},
		{"alter rebuilds under a fresh identity", with(map[string]string{"orders": "13"}), "orders", false, false, with(map[string]string{"orders": "13"})},
		{"alter moves to a seen identity", with(map[string]string{"orders": "7"}), "orders", false, false, nil},
		{"alter moves to another table's identity", with(map[string]string{"orders": "11"}), "orders", false, false, nil},
		{"alter of a table the lease did not create", with(map[string]string{"other": "13"}), "other", false, false, nil},
		{"altered table disappears", with(map[string]string{"orders": ""}), "orders", false, false, nil},
		{"untouched table changes", with(map[string]string{"customers": "14"}), "orders", false, false, nil},
		{"untouched table disappears", with(map[string]string{"customers": ""}), "orders", false, false, nil},
		{"unrelated table appears", with(map[string]string{"stray": "15"}), "orders", false, false, nil},
		{"rejected alter keeps its identity", base, "orders", false, true, base},
	}
	for _, tc := range cases {
		before := maps.Clone(base)
		got, err := mysqlIdentityDelta(base, tc.observed, tc.table, tc.creates, tc.rejected, seen)
		if tc.want == nil {
			if err == nil {
				t.Errorf("%s: accepted %v", tc.name, got)
			}
		} else if err != nil || !maps.Equal(got, tc.want) {
			t.Errorf("%s: got %v, %v; want %v", tc.name, got, err, tc.want)
		}
		if !maps.Equal(base, before) {
			t.Fatalf("%s: the rule modified the lease record", tc.name)
		}
	}
}
