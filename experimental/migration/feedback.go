package migration

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Only the native adapter supplies vetted build diagnostics. Never relay
// arbitrary adapter text, catalog fingerprints or native error messages.
func correctionDetail(factory ScratchFactory, attempt Attempt, catalog Catalog, names NameMap) string {
	switch factory.(type) {
	case *NativeScratch, *nativeScratch:
	default:
		return ""
	}
	if attempt.Stage == StagePolicy && attempt.Issue == "script_refused" {
		program, err := parseScratchDDL(ValidationRequest{Catalog: catalog, Names: names, Script: attempt.Script})
		var finding *syntaxFinding
		if errors.As(err, &finding) {
			return finding.Error()
		}
		if err == nil && names.Profile.Engine == "mysql" && !allowedMySQLProgram(program) {
			return "MySQL rehearsal permits plain table definitions with stable identities only"
		}
		return "candidate does not parse as a complete script in the permitted DDL subset"
	}
	if attempt.Stage == StageBuild || attempt.Stage == StageStructure {
		return attempt.Build.Detail
	}
	return ""
}

// The two shapes have already been projected into the target namespace.
// Report a bounded set of differences using only names from the frozen map.
// Defaults and expressions are never echoed from database read-back.
func shapeDifference(want, got []comparisonTable) string {
	var diffs []string
	add := func(message string) {
		if len(diffs) < 6 && len(message) <= 320 {
			diffs = append(diffs, message)
		}
	}
	if len(want) != len(got) {
		return fmt.Sprintf("table count expected %d, observed %d", len(want), len(got))
	}
	for i, t := range want {
		other := got[i]
		if t.Name != other.Name {
			add(fmt.Sprintf("table %q missing or renamed", t.Name))
			continue
		}
		if len(t.Columns) != len(other.Columns) {
			add(fmt.Sprintf("table %q column count expected %d, observed %d", t.Name, len(t.Columns), len(other.Columns)))
			continue
		}
		for j, col := range t.Columns {
			seen := other.Columns[j]
			if col == seen {
				continue
			}
			at := fmt.Sprintf("column %q.%q", t.Name, col.Name)
			if col.Name != seen.Name {
				add(fmt.Sprintf("%s missing at position %d", at, j+1))
				continue
			}
			if col.Nullable != seen.Nullable {
				add(fmt.Sprintf("%s nullable expected %t, observed %t", at, col.Nullable, seen.Nullable))
			}
			if col.HasDefault != seen.HasDefault || col.Default != seen.Default || col.OnUpdateClock != seen.OnUpdateClock {
				add(at + " default differs")
			}
			if col.CheckCollation != seen.CheckCollation {
				add(at + " text check collation differs")
			}
			if col.Generated != seen.Generated || col.Stored != seen.Stored {
				add(at + " generated expression or storage differs")
			}
			if col.Identity != seen.Identity {
				add(at + " identity mode, seed, increment or options differ")
			}
			if col.Bits != seen.Bits || col.Precision != seen.Precision || col.Scale != seen.Scale || col.Unsigned != seen.Unsigned || col.TypedDeclaration != seen.TypedDeclaration {
				add(at + " type or dimensions differ")
			}
		}
		if len(t.Objects) != len(other.Objects) {
			add(fmt.Sprintf("table %q key, constraint and index count expected %d, observed %d", t.Name, len(t.Objects), len(other.Objects)))
		}
		observed := make(map[[2]string]comparisonObject, len(other.Objects))
		for _, obj := range other.Objects {
			observed[[2]string{obj.Kind, obj.Name}] = obj
		}
		for _, obj := range t.Objects {
			at := fmt.Sprintf("%s %q on %q", obj.Kind, obj.Name, t.Name)
			seen, ok := observed[[2]string{obj.Kind, obj.Name}]
			if !ok {
				add(at + " missing or differently classified")
				continue
			}
			switch {
			case obj.OnUpdate != seen.OnUpdate || obj.OnDelete != seen.OnDelete:
				add(at + " referential actions differ")
			case !slices.Equal(obj.Columns, seen.Columns) || !slices.Equal(obj.Descending, seen.Descending):
				add(at + " column list or sort order differs")
			case obj.RefTable != seen.RefTable || !slices.Equal(obj.RefColumns, seen.RefColumns):
				add(at + " referenced key differs")
			case !slices.Equal(obj.Checks, seen.Checks):
				add(at + " check predicate differs")
			case obj.Clustered != seen.Clustered || obj.Enabled != seen.Enabled || obj.Deferred != seen.Deferred || obj.Trusted != seen.Trusted:
				add(at + " storage or enforcement differs")
			}
		}
	}
	if len(diffs) == 0 {
		return "catalog shape differs"
	}
	return strings.Join(diffs, ". ")
}
