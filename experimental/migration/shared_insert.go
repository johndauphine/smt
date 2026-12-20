package migration

// The shared domain is an insert-only qualification of explicitly projected
// storage. Never authorize a whole script, a deployment or broader operations
// from this decision. Both structural read-back and every observation must pass.

import (
	"slices"
	"strings"

	"github.com/johndauphine/smt/internal/driver"
)

const sharedAuthorInstructions = ` Cross-engine insert domain: supply dates and timestamps in 2001-2036. Use UTC Z instants with at most six fractional digits and respect any lower native precision. For legacy datetime and smalldatetime use whole minutes. Omit generated identities and bind a fixed UUID for every UUID field. Use checked_upper values in uppercase and checked_lower in lowercase. Use simple lowercase alphanumeric text in ordinary fields. Use small exactly representable floats like 1.5. Choose amounts and quantities giving exact computed results without rounding. Use integer-only JSON numbers. Exercise all checks with positive inserts before any final rejection probes.`

func insertScope(ops []Operation) bool { return len(ops) == 1 && ops[0] == Insert }

func targetPairAllowed(c Catalog, p EngineProfile, required []Operation) bool {
	if !p.SharedInserts {
		return typedPairAllowed(c, p.Engine)
	}
	return insertScope(required) && len(sharedLimits(c, p.Engine)) > 0
}

func validSharedEvidence(b Bundle) bool {
	p := b.TargetNames.Profile
	if b.Catalog.Profile.SharedInserts || b.SourceNames.Profile.SharedInserts {
		return false
	}
	if !p.SharedInserts {
		return len(b.Report.Limitations) == 0 && typedPairAllowed(b.Catalog, p.Engine)
	}
	return b.Hybrid && insertScope(b.Report.Required) && len(b.Report.Limitations) > 0 && slices.Equal(b.Report.Limitations, sharedLimits(b.Catalog, p.Engine))
}

func sharedLimits(c Catalog, target string) []string {
	if c.Version != CatalogVersion || c.Engine == target || !programEngine(c.Engine) || !programEngine(target) || !sharedEnvironment(c) || !pairDomainsAllowed(c, target, true) {
		return nil
	}
	out := []string{"Verification covers only the frozen inserts. Updates, deletes, explicit identities, native range and length limits, case, accent and padding rules and uniqueness outside the tested alphabet are unverified.",
		"Test dates and timestamps use 2001–2036 and at most six fractional digits. Clock defaults compare presence. UUID inputs are fixed. Computed rounding and floating-point equivalence extend only to the tested values."}
	out = append(out, map[string]string{
		"mssql":    "Legacy datetimes use whole minutes, money uses fixed decimal, and legacy large values use target text or binary storage.",
		"mysql":    "Generated keys use the target identity range. ON UPDATE clocks are insert defaults only. Enum and set values use declared labels in text storage. Virtual expressions may be stored.",
		"postgres": "One-dimensional arrays and documents use target text or JSON storage. Email checks cover the supported ASCII address alphabet.",
	}[c.Engine])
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
