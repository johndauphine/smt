package migration

import "testing"

// TestAcceptUnsignedWidening pins the cross-engine rule: an unsigned source
// integer matches a target column that holds its whole range, and still
// differs from one that does not.
func TestAcceptUnsignedWidening(t *testing.T) {
	cases := []struct {
		name     string
		want     comparisonColumn
		got      comparisonColumn
		accepted bool
	}{
		{"int unsigned to bigint", comparisonColumn{Bits: 32, Unsigned: true}, comparisonColumn{Bits: 64}, true},
		{"int unsigned to int", comparisonColumn{Bits: 32, Unsigned: true}, comparisonColumn{Bits: 32}, false},
		{"smallint unsigned to int", comparisonColumn{Bits: 16, Unsigned: true}, comparisonColumn{Bits: 32}, true},
		{"mediumint unsigned to int", comparisonColumn{Bits: 24, Unsigned: true}, comparisonColumn{Bits: 32}, true},
		{"tinyint unsigned to SQL Server tinyint", comparisonColumn{Bits: 8, Unsigned: true}, comparisonColumn{Bits: 8, Unsigned: true}, true},
		{"SQL Server tinyint to smallint", comparisonColumn{Bits: 8, Unsigned: true}, comparisonColumn{Bits: 16}, true},
		{"bigint unsigned to numeric(20,0)", comparisonColumn{Bits: 64, Unsigned: true}, comparisonColumn{Precision: 20}, true},
		{"bigint unsigned to numeric(19,0)", comparisonColumn{Bits: 64, Unsigned: true}, comparisonColumn{Precision: 19}, false},
		{"bigint unsigned to numeric(22,2)", comparisonColumn{Bits: 64, Unsigned: true}, comparisonColumn{Precision: 22, Scale: 2}, false},
		{"bigint unsigned identity to bigint", comparisonColumn{Bits: 64, Unsigned: true}, comparisonColumn{Bits: 64}, false},
		{"signed int to bigint stays a difference", comparisonColumn{Bits: 32}, comparisonColumn{Bits: 64}, false},
	}
	for _, tc := range cases {
		tc.want.Name, tc.got.Name = "id", "id"
		want := []comparisonTable{{Name: "t", Columns: []comparisonColumn{tc.want}}}
		got := []comparisonTable{{Name: "t", Columns: []comparisonColumn{tc.got}}}
		acceptUnsignedWidening(want, got)
		if matched := jsonDigest(want) == jsonDigest(got); matched != tc.accepted {
			t.Errorf("%s: matched = %t, want %t", tc.name, matched, tc.accepted)
		}
	}
}
