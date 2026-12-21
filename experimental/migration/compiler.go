package migration

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/driver/mssql"
	"github.com/johndauphine/smt/internal/driver/mysql"
	"github.com/johndauphine/smt/internal/driver/postgres"
)

const CompilerVersion = 1

type EngineProfile struct {
	Engine, Version, Namespace string
	// FoldNames is required for verified case-insensitive environments. The
	// default profiles use conservative folding for SQL Server and MySQL.
	FoldNames bool
	// SharedInserts is set only on the target of a hybrid insert rehearsal.
	SharedInserts bool `json:",omitempty"`
	// SharedWrites identifies a connected hybrid insert, update and delete suite.
	SharedWrites bool `json:",omitempty"`
}

type Capabilities struct {
	Engine          string
	IdentifierLimit int
	IdentifierBytes bool
	NativeInt64     bool
	Metadata        bool
}

// EngineCapabilities describes implemented preparation features only. It
// confers no capability to connect to an engine or execute generated SQL.
func EngineCapabilities(engine string) (Capabilities, bool) {
	switch driver.Canonicalize(engine) {
	case "postgres":
		return Capabilities{"postgres", 63, true, true, true}, true
	case "mssql":
		return Capabilities{"mssql", 128, false, true, true}, true
	case "mysql":
		return Capabilities{"mysql", 64, false, true, true}, true
	default:
		return Capabilities{}, false
	}
}

type NameBinding struct {
	Kind, Table, Logical, Physical string
}

type NameMap struct {
	Profile EngineProfile
	Names   []NameBinding
}

type Parameter struct {
	Value Value
	// Producer is the one-based producing step for a generated-row reference.
	Producer int
}

// NativeInt64 returns the typed value of a bound integer. References are
// resolved by the adapter from the specified producer and observed column.
func (p Parameter) NativeInt64() (int64, error) {
	if p.Value.Kind != Int64 || p.Producer != 0 || !validNumber(p.Value.Text) {
		return 0, fmt.Errorf("parameter is not an exact native int64")
	}
	return strconv.ParseInt(p.Value.Text, 10, 64)
}

type CompiledStep struct {
	SQL    string
	Params []Parameter
}

type PairedActions struct {
	Version int
	Source  []CompiledStep
	Target  []CompiledStep
	Digest  string
}

// FreezeNames builds an injective mapping for tables, columns and declared
// side objects. Case collision checks also apply to caller-chosen physical
// spellings. It refuses possible server truncation.
func FreezeNames(catalog Catalog, profile EngineProfile, replacements []NameBinding) (NameMap, error) {
	caps, ok := EngineCapabilities(profile.Engine)
	if !ok {
		return NameMap{}, fmt.Errorf("unsupported compilation engine")
	}
	profile.Engine = caps.Engine
	if profile.Engine != "postgres" {
		profile.FoldNames = true // conservative when a collation is unknown
	}
	valid := func(id string) bool {
		if !utf8.ValidString(id) || id == "" || strings.ContainsRune(id, 0) {
			return false
		}
		size := utf8.RuneCountInString(id)
		if caps.IdentifierBytes {
			size = len(id)
		}
		return size <= caps.IdentifierLimit
	}
	if profile.Namespace != "" && !valid(profile.Namespace) {
		return NameMap{}, fmt.Errorf("invalid compilation namespace")
	}
	type key struct{ kind, table, logical string }
	overrides := make(map[key]string, len(replacements))
	for _, v := range replacements {
		k := key{v.Kind, v.Table, v.Logical}
		if _, exists := overrides[k]; exists || !valid(v.Physical) {
			return NameMap{}, fmt.Errorf("invalid or duplicate name override")
		}
		overrides[k] = v.Physical
	}
	out := NameMap{Profile: profile}
	seen := make(map[[2]string]bool)
	add := func(kind, table, name string, objectKind ObjectKind) error {
		k := key{kind, table, name}
		physical, override := overrides[k]
		if override {
			delete(overrides, k)
		} else {
			physical = name
			if caps.Engine != catalog.Engine {
				// MySQL's primary key always has a table-local name.
				// On SQL Server and PostgreSQL its target name instead
				// competes with other schema objects. Bind it before
				// either the model or the compiler sees the mapping.
				switch {
				case objectKind == PrimaryObject && caps.Engine == "mysql":
					physical = "PRIMARY"
				case objectKind == PrimaryObject && catalog.Engine == "mysql":
					physical = driver.NormalizeIdentifier(caps.Engine, "pk_"+table)
				default:
					physical = driver.NormalizeIdentifier(caps.Engine, name)
				}
			}
		}
		if !valid(physical) {
			return fmt.Errorf("invalid physical name for %s %q", kind, name)
		}
		namespace := "table"
		switch kind {
		case "column":
			namespace = "column:" + table
		case "constraint":
			namespace = "constraint:" + table
			switch {
			case caps.Engine == "mssql",
				caps.Engine == "mysql" && (objectKind == ForeignObject || objectKind == CheckObject):
				namespace = "constraint"
			case caps.Engine == "postgres" && (objectKind == PrimaryObject || objectKind == UniqueObject):
				namespace = "table" // backing indexes share the relation namespace
			}
		case "index":
			if caps.Engine != "postgres" {
				namespace = "index:" + table
			}
		}
		folded := physical
		if profile.FoldNames {
			folded = strings.ToLower(folded)
		}
		scoped := [2]string{namespace, folded}
		if seen[scoped] {
			return fmt.Errorf("physical name collision for %s %q", kind, name)
		}
		seen[scoped] = true
		out.Names = append(out.Names, NameBinding{kind, table, name, physical})
		return nil
	}
	for _, table := range catalog.Tables {
		if err := add("table", table.Name, table.Name, ""); err != nil {
			return NameMap{}, err
		}
		for _, column := range table.Columns {
			if err := add("column", table.Name, column, ""); err != nil {
				return NameMap{}, err
			}
		}
		for _, constraint := range table.Constraints {
			var kind ObjectKind
			for _, obj := range table.Objects {
				if obj.Name == constraint && obj.Kind != IndexObject && obj.Kind != UniqueIndexObject {
					kind = obj.Kind
					break
				}
			}
			if err := add("constraint", table.Name, constraint, kind); err != nil {
				return NameMap{}, err
			}
		}
		for _, object := range table.Objects {
			if object.Kind == IndexObject || object.Kind == UniqueIndexObject {
				if err := add("index", table.Name, object.Name, object.Kind); err != nil {
					return NameMap{}, err
				}
			}
		}
	}
	if len(overrides) != 0 {
		return NameMap{}, fmt.Errorf("name override refers to an object outside the catalog")
	}
	return out, nil
}

func (m NameMap) lookup(kind, table, logical string) (string, bool) {
	for _, b := range m.Names {
		if b.Kind == kind && b.Table == table && b.Logical == logical {
			return b.Physical, true
		}
	}
	return "", false
}

func dialectFor(engine string) driver.Dialect {
	switch engine {
	case "postgres":
		return &postgres.Dialect{}
	case "mssql":
		return &mssql.Dialect{}
	case "mysql":
		return &mysql.Dialect{}
	}
	return nil
}

// CompileCase pairs the same logical writes using fixed dialect templates.
// The returned SQL is a test action, never a candidate or a model output.
func CompileCase(c Case, catalog Catalog, source, target NameMap, required []Operation) (PairedActions, error) {
	if !validScope(required) || !validCase(c, catalog, required) ||
		source.Profile.sharedProjection() || !typedPairAllowed(catalog, source.Profile.Engine) || !targetPairAllowed(catalog, target.Profile, required) ||
		reviewSharedCases([]Case{c}, catalog, target.Profile).Issue != "" || target.Profile.SharedWrites && reviewMutationInputs(catalog, c, target.Profile).Issue != "" {
		return PairedActions{}, fmt.Errorf("case is outside the catalog or supported action grammar")
	}
	a, err := compileFor(c, source, catalog)
	if err != nil {
		return PairedActions{}, err
	}
	b, err := compileFor(c, target, catalog)
	if err != nil {
		return PairedActions{}, err
	}
	return pairActions(a, b), nil
}

func pairActions(source, target []CompiledStep) PairedActions {
	compiled := PairedActions{Version: CompilerVersion, Source: source, Target: target}
	compiled.Digest = jsonDigest(compiled)
	return compiled
}

func cloneNames(names NameMap) NameMap {
	names.Names = slices.Clone(names.Names)
	return names
}

func compileFrozen(tests []FrozenCase, catalog Catalog, source, target NameMap, required []Operation) error {
	for i := range tests {
		pair, err := CompileCase(tests[i].Case, catalog, source, target, required)
		if err != nil {
			return err
		}
		tests[i].Actions = pair
	}
	return nil
}

func cloneActions(a PairedActions) PairedActions {
	clone := func(steps []CompiledStep) []CompiledStep {
		result := slices.Clone(steps)
		for i := range result {
			result[i].Params = slices.Clone(result[i].Params)
		}
		return result
	}
	a.Source, a.Target = clone(a.Source), clone(a.Target)
	return a
}

func compileFor(c Case, bindings NameMap, catalog Catalog) ([]CompiledStep, error) {
	dialect := dialectFor(bindings.Profile.Engine)
	if dialect == nil {
		return nil, fmt.Errorf("unsupported action dialect")
	}
	steps := make([]CompiledStep, 0, len(c.Steps))
	producers := make(map[string]int)
	for i, a := range c.Steps {
		table, ok := bindings.lookup("table", a.Table, a.Table)
		if !ok {
			return nil, fmt.Errorf("missing table name binding")
		}
		if bindings.Profile.Namespace != "" {
			table = dialect.QualifyTable(bindings.Profile.Namespace, table)
		} else {
			table = dialect.QuoteIdentifier(table)
		}
		var step CompiledStep
		field := func(column string) (string, error) {
			name, ok := bindings.lookup("column", a.Table, column)
			if !ok {
				return "", fmt.Errorf("missing column name binding")
			}
			return dialect.QuoteIdentifier(name), nil
		}
		value := func(columnName string, v Value) (string, error) {
			switch v.Kind {
			case Null:
				return "NULL", nil
			case Number:
				if validNumber(v.Text) {
					return v.Text, nil
				}
			case Int64, Reference, Text, Bytes, Date, Time, LocalTimestamp, Boolean, OffsetTimestamp:
				if bindings.Profile.sharedProjection() && bindings.Profile.Engine == "mysql" {
					table, _ := catalog.table(a.Table)
					col, _ := columnFact(table, columnName)
					shape, _ := columnTypedShape(catalog.Engine, col)
					adapted, err := sharedParameter(shape, v)
					if err != nil {
						return "", err
					}
					v = adapted
				}
				param := Parameter{Value: v}
				if v.Kind == Reference {
					param.Producer = producers[v.From]
					if param.Producer < 1 {
						return "", fmt.Errorf("reference lacks a unique producer")
					}
				}
				step.Params = append(step.Params, param)
				placeholder := dialect.ParameterPlaceholder(len(step.Params))
				if bindings.Profile.Engine == "postgres" {
					table, _ := catalog.table(a.Table)
					col, _ := columnFact(table, columnName)
					if shape, ok := columnTypedShape(catalog.Engine, col); ok {
						if bindings.Profile.sharedProjection() && shape.special == "json" {
							shape.special = "jsonb"
						}
						placeholder = shape.postgresBind(placeholder)
					}
				}
				return placeholder, nil
			}
			return "", fmt.Errorf("unsupported action value")
		}
		var columns, values, assignments, predicates []string
		for _, name := range sortedKeys(a.Values) {
			column, err := field(name)
			if err != nil {
				return nil, err
			}
			operand, err := value(name, a.Values[name])
			if err != nil {
				return nil, err
			}
			columns, values = append(columns, column), append(values, operand)
			assignments = append(assignments, column+" = "+operand)
		}
		for _, name := range sortedKeys(a.Where) {
			column, err := field(name)
			if err != nil {
				return nil, err
			}
			v := a.Where[name]
			if v.Kind == Null {
				predicates = append(predicates, column+" IS NULL")
				continue
			}
			operand, err := value(name, v)
			if err != nil {
				return nil, err
			}
			predicates = append(predicates, column+" = "+operand)
		}
		switch a.Op {
		case Insert:
			if len(columns) > 0 {
				step.SQL = "INSERT INTO " + table + " (" + strings.Join(columns, ", ") + ") VALUES (" + strings.Join(values, ", ") + ")"
			} else if bindings.Profile.Engine == "mysql" {
				step.SQL = "INSERT INTO " + table + " () VALUES ()"
			} else {
				step.SQL = "INSERT INTO " + table + " DEFAULT VALUES"
			}
			producers[a.Table] = i + 1
		case Update:
			step.SQL = "UPDATE " + table + " SET " + strings.Join(assignments, ", ") + " WHERE " + strings.Join(predicates, " AND ")
		case Delete:
			step.SQL = "DELETE FROM " + table + " WHERE " + strings.Join(predicates, " AND ")
		}
		steps = append(steps, step)
	}
	return steps, nil
}

func sortedKeys(values map[string]Value) []string {
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
