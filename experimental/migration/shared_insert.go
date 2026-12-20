package migration

// Hybrid scratch verification keeps the insert-only projection separate from
// the connected write projection. Partial scopes use the ordinary pair rules.
// Both projections must pass catalog read-back and behavioural comparison.

import (
	"slices"
	"strings"

	"github.com/johndauphine/smt/internal/driver"
)

const sharedAuthorInstructions = ` Cross-engine test domain: supply dates and timestamps in 2001-2036. Use UTC Z instants with at most six fractional digits and respect any lower native precision. For legacy datetime and smalldatetime use whole minutes. Omit generated identities and bind a fixed UUID for every UUID field. Use checked_upper values in uppercase and checked_lower in lowercase. Use simple lowercase alphanumeric text in ordinary fields. Use small exactly representable floats like 1.5. Choose amounts and quantities giving exact computed results without rounding. Use integer-only JSON numbers. Exercise all checks with positive inserts before any final rejection probes.`

func insertScope(ops []Operation) bool { return len(ops) == 1 && ops[0] == Insert }

func (p EngineProfile) sharedProjection() bool { return p.SharedInserts || p.SharedWrites }

func targetPairAllowed(c Catalog, p EngineProfile, required []Operation) bool {
	if !p.sharedProjection() {
		return typedPairAllowed(c, p.Engine)
	}
	if p.SharedInserts == p.SharedWrites || p.SharedInserts != insertScope(required) {
		return false
	}
	return len(sharedScopeLimits(c, p.Engine, required)) > 0
}

// Render and read-back have the frozen profile but no operation list.
// Recheck that the catalog is eligible for the selected projection.
func (p EngineProfile) projectionAllowed(c Catalog) bool {
	if p.SharedWrites {
		return targetPairAllowed(c, p, []Operation{Insert, Update, Delete})
	}
	return p.SharedInserts && len(sharedLimits(c, p.Engine)) > 0
}

func validSharedEvidence(b Bundle) bool {
	p := b.TargetNames.Profile
	if b.Catalog.Profile.sharedProjection() || b.SourceNames.Profile.sharedProjection() || !targetPairAllowed(b.Catalog, p, b.Report.Required) {
		return false
	}
	if !p.sharedProjection() {
		return len(b.Report.Limitations) == 0
	}
	if p.SharedWrites {
		// The scenario is always frozen first. Independent probes and
		// controls cannot supply missing steps of a connected scenario.
		if len(b.Tests) == 0 || b.Tests[0].Control || b.Tests[0].Case.ID != connectedID ||
			!validConnected(b.Tests[0].Case, proposalLayout(b.Catalog, b.Report.Required), false) {
			return false
		}
	}
	return b.Hybrid && slices.Equal(b.Report.Limitations, sharedScopeLimits(b.Catalog, p.Engine, b.Report.Required))
}

func sharedLimits(c Catalog, target string) []string {
	return sharedScopeLimits(c, target, []Operation{Insert})
}

// The wider scope depends on a complete connected layout. A short suite
// or partial scope must never silently reuse the insert-only equivalences.
func sharedScopeLimits(c Catalog, target string, ops []Operation) []string {
	if c.Version != CatalogVersion || c.Engine == target || !programEngine(c.Engine) || !programEngine(target) || !sharedEnvironment(c) || !pairDomainsAllowed(c, target, true) {
		return nil
	}
	var out []string
	if insertScope(ops) {
		// Preserve the exact limitation record of existing bundles.
		out = []string{"Verification covers only the frozen inserts. Updates, deletes, explicit identities, native range and length limits, case, accent and padding rules and uniqueness outside the tested alphabet are unverified.",
			"Test dates and timestamps use 2001–2036 and at most six fractional digits. Clock defaults compare presence. UUID inputs are fixed. Computed rounding and floating-point equivalence extend only to the tested values."}
	} else {
		if !validScope(ops) || len(untested(ops)) != 0 || !sharedSelectorsAllowed(c, target, proposalLayout(c, ops)) {
			return nil
		}
		out = []string{"Verification covers the frozen inserts, direct updates and child-first deletes. Explicit identities, native capacity limits, general collation and uniqueness rules, and unexercised cascade paths remain unverified.",
			"Test dates and timestamps use 2001–2036 and at most six fractional digits. Supplied clock changes compare exact values. Implicit clock defaults compare presence. UUIDs are fixed. Computed rounding and floating-point equivalence cover only the tested values."}
	}
	switch c.Engine {
	case "mssql":
		out = append(out, "Legacy datetimes use whole minutes, money uses fixed decimal, and legacy large values use target text or binary storage.")
	case "postgres":
		out = append(out, "One-dimensional arrays and documents use target text or JSON storage. Email checks cover the supported ASCII address alphabet.")
	case "mysql":
		if insertScope(ops) {
			out = append(out, "Generated keys use the target identity range. ON UPDATE clocks are insert defaults only. Enum and set values use declared labels in text storage. Virtual expressions may be stored.")
		} else {
			out = append(out, "Generated keys use the target identity range. Enum and set labels use text storage. Virtual expressions may be stored.")
			if hasAutomaticClocks(c) {
				out = append(out, "MySQL ON UPDATE columns receive explicit timestamps on direct writes. Automatic timestamp refresh on the target is unverified.")
			}
		}
	}
	if target == "mysql" || c.Engine == "mysql" {
		out = append(out, "MySQL TIMESTAMP values use a UTC session. The comparison covers instants and excludes stored offsets.")
	}
	if c.Engine == "mysql" && target == "postgres" {
		out = append(out, "Unsigned BIGINT identity is limited to the signed PostgreSQL BIGINT range.")
	}
	return out
}

// Physical projection requires the advertised UTC session and default key
// generator settings on both sides of the comparison.
func sharedEnvironment(c Catalog) bool {
	switch c.Engine {
	case "mysql":
		return slices.Contains(c.Settings, Setting{"time_zone", "+00:00"}) &&
			slices.Contains(c.Settings, Setting{"auto_increment_increment", "1"}) &&
			slices.Contains(c.Settings, Setting{"auto_increment_offset", "1"})
	case "postgres":
		return slices.Contains(c.Settings, Setting{"timezone", "UTC"}) && slices.ContainsFunc(c.Settings, func(s Setting) bool { return s.Name == "lc_collate" && sharedLocale(s.Value) })
	}
	return c.Engine == "mssql"
}

func sharedColumnAllowed(src string, col ColumnFact, s typedShape, typed bool) bool {
	if !typed {
		shape, err := numericColumnShape(src, col)
		if err != nil {
			return false
		}
		id := col.Identity
		if id == nil {
			return true
		}
		if _, err := identityOptions(src, col); err != nil || id.Seed != "1" || id.Increment != "1" {
			return false
		}
		if src == "postgres" {
			lo, hi := identityLimits(shape.bits, false)
			return id.Min == lo && id.Max == hi && id.Cache == "1"
		}
		return true
	}
	if col.Identity != nil {
		return false
	}
	switch s.special {
	case "", "char", "enum", "set", "uuid", "uuid_char", "json", "jsonb", "bigint[]", "text[]", "timestamp", "binary", "varbinary", "tinyblob", "blob", "mediumblob", "money", "smallmoney", "text", "ntext", "image", "datetime", "smalldatetime", "real", "float", "double", "double precision":
		return true
	}
	return false
}

func sharedCollation(target, source string) string {
	ci := strings.Contains(strings.ToLower(source), "_ci")
	switch target {
	case "mssql":
		if ci {
			return "SQL_Latin1_General_CP1_CI_AS"
		}
		return sqlServerTextCollation
	case "mysql":
		if ci {
			return "utf8mb4_unicode_ci"
		}
		return "utf8mb4_0900_as_cs"
	}
	return "other:default"
}

func adaptSharedColumn(target string, col *driver.Column) error {
	if col.Generation != nil {
		generated, err := col.Generation.ProjectGenerated(target)
		if err != nil {
			return err
		}
		col.Generation = generated
		if target == "postgres" {
			col.ComputedPersisted = true
		}
	}
	col.OnUpdateExpression = ""
	if col.DatetimePrecision != nil && *col.DatetimePrecision > 6 {
		n := 6
		col.DatetimePrecision = &n
	}
	return nil
}
