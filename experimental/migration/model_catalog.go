package migration

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/johndauphine/smt/internal/ddl/gaps"
	"github.com/johndauphine/smt/internal/driver"
	"github.com/johndauphine/smt/internal/expr"
)

// The provider gets typed schema facts, not raw definitions, query text,
// connection details, arbitrary catalog settings, comments or source rows.
func modelDescription(c Catalog) (string, error) { return describeForModel(c, nil) }

// hybridDescription describes a hybrid run's catalog. The expressions at
// admitted gap sites passed the fragment grammar in the source dialect,
// so they are disclosed as written; every other expression is normalized
// or refused as in modelDescription.
func hybridDescription(c Catalog) (string, error) {
	admitted, err := hybridAdmission(c)
	if err != nil {
		return "", err
	}
	return describeForModel(c, admitted)
}

// irCheckDescription renders a native CHECK definition through the
// expression IR in its own dialect. It refuses any predicate that does not
// parse closed, so no unparsed source text reaches the model.
func irCheckDescription(engine string, table Table, definition string) (string, bool) {
	quote := dialectFor(engine).QuoteIdentifier
	return irCheckSQL(engine, table, definition, func(name string) (string, bool) { return quote(name), true })
}

// irCheckSQL renders a CHECK definition that the numeric term grammar
// (parseCatalogCheck) refuses through the expression IR, in the engine's
// own dialect, within the fallback scope described in check_canonical.go.
// column renders each referenced column, so a caller can write bound
// scratch names. Anything outside the scope refuses.
func irCheckSQL(engine string, table Table, definition string, column func(string) (string, bool)) (string, bool) {
	n, columns, ok := irCheckParse(engine, table, definition, column)
	if !ok {
		return "", false
	}
	dialect := driver.Canonicalize(engine)
	quote := func(name string) string {
		col, _ := columns(name)
		return col.name
	}
	text, err := expr.Render(n, expr.Opts{Target: dialect, Source: dialect, Kind: "check", Columns: irColumnInfo(engine, table), QuoteIdent: quote})
	return text, err == nil
}

// irCheckCanonical is the read-back form of an IR check: the canonical
// serialisation with projected names, equal across engines for
// equivalently stored predicates.
func irCheckCanonical(engine string, table Table, definition string, project func(string) (string, bool)) (string, bool) {
	n, columns, ok := irCheckParse(engine, table, definition, project)
	if !ok {
		return "", false
	}
	return canonicalCheck(n, columns)
}

// irCheckParse parses a definition into a closed IR tree within the
// fallback scope. columns resolves each identifier to its in-scope column
// with the caller's name; the canonical pass proves every node is in scope.
func irCheckParse(engine string, table Table, definition string, name func(string) (string, bool)) (expr.Node, func(string) (checkColumn, bool), bool) {
	definition = nativeCheckBody(engine, definition)
	n := expr.ParseCheck(definition, driver.Canonicalize(engine))
	if n == nil || !expr.Closed(n) {
		return nil, nil, false
	}
	patternCol, kind := textCheck(engine, n)
	var classes checkClasses
	columns := func(ident string) (checkColumn, bool) {
		for _, col := range table.ColumnFacts {
			if !strings.EqualFold(col.Name, ident) {
				continue
			}
			// Typed shapes first, so MySQL tinyint(1) stays Boolean; exact
			// numerics (integers, decimal, numeric; never floats) have no
			// typed shape and are classified by numericType.
			shape, typed := columnTypedShape(engine, col)
			found := checkColumn{boolean: typed && shape.kind == Boolean, numeric: !typed && numericType(col.NativeType)}
			if typed && (shape.kind == Date || shape.kind == Time || shape.kind == LocalTimestamp || shape.kind == OffsetTimestamp) {
				found.temporal = shape.kind
				classes.temporal = true
			}
			if !found.boolean && !found.numeric && found.temporal == "" && (!typed || shape.kind != Text) {
				return checkColumn{}, false
			}
			classes.boolean = classes.boolean || found.boolean
			classes.numeric = classes.numeric || found.numeric
			if patternCol == col.Name && typed && shape.kind == Text && (kind == "email" || kind == "color") {
				found.pattern = kind
			}
			classes.text = classes.text || typed && shape.kind == Text
			bound, ok := name(col.Name)
			found.name = bound
			return found, ok
		}
		return checkColumn{}, false
	}
	// The canonical pass walks every node, so a reference outside the
	// table, an out-of-scope column or node refuses the whole predicate.
	if _, ok := canonicalCheck(n, columns); !ok {
		return nil, nil, false
	}
	if !checkCastsAllowed(engine, definition, classes) {
		return nil, nil, false
	}
	return n, columns, true
}

// irColumnInfo gives the renderer each column's Boolean/Textual class.
func irColumnInfo(engine string, table Table) map[string]expr.ColInfo {
	columns := make(map[string]expr.ColInfo, len(table.ColumnFacts))
	for _, col := range table.ColumnFacts {
		shape, _ := columnTypedShape(engine, col)
		columns[strings.ToLower(col.Name)] = expr.ColInfo{Boolean: shape.kind == Boolean, Textual: shape.kind == Text}
	}
	return columns
}

func describeForModel(c Catalog, admitted map[hybridSite]bool) (string, error) {
	if c.Version == 0 {
		return c.Description, nil
	} // explicit scripted library input
	copy := cloneCatalog(c)
	for i := range copy.Tables {
		table := &copy.Tables[i]
		for j := range table.ColumnFacts {
			col := &table.ColumnFacts[j]
			// The declaration is derived from the original facts, before the
			// collation is replaced below: "neutral" is no catalog collation.
			native, err := scratchTypeSQL(c.Engine, *col)
			if err != nil {
				return "", fmt.Errorf("column %q.%q: %w", table.Name, col.Name, err)
			}
			shape, typed := checkedDomain(c.Engine, *table, *col)
			if !typed || shape.kind != Text {
				col.Collation = ""
			} else if shape.check != "" {
				col.Collation = "checked_" + shape.check
			} else if shape.neutral {
				// The models see one marker, explained in their instructions,
				// in place of the many non-binary collation names.
				col.Collation = "neutral"
			}
			col.NativeType = native
			if typed && col.HasDefault {
				class, ok := typedDefault(c.Engine, shape, col.Default)
				if !ok {
					return "", fmt.Errorf("column %q.%q: typed default is outside the literal and clock scope", table.Name, col.Name)
				}
				if col.Default, err = typedDefaultSQL(c.Engine, shape, class); err != nil {
					return "", fmt.Errorf("column %q.%q: %w", table.Name, col.Name, err)
				}
			} else if col.HasDefault && admitted[hybridSite{gaps.Default, table.Name, col.Name}] {
				col.Default = strings.TrimSpace(col.Default)
			} else if col.HasDefault {
				col.Default, err = normalizeDefault(c.Engine, col.Default)
				if err != nil {
					return "", fmt.Errorf("column %q.%q: %w", table.Name, col.Name, err)
				}
			}
			if col.Computed != "" {
				g, err := generatedExpression(c.Engine, c.Tables[i], c.Tables[i].ColumnFacts[j])
				if err != nil {
					return "", err
				}
				col.Computed = g.SQL(dialectFor(c.Engine).QuoteIdentifier)
			}
		}
		for j := range table.Objects {
			o := &table.Objects[j]
			o.RefSchema, o.Predicate = "", ""
			if o.Kind == CheckObject && admitted[hybridSite{gaps.Check, table.Name, o.Name}] {
				o.Definition = strings.TrimSpace(o.Definition)
			} else if o.Kind == CheckObject {
				terms, err := parseCatalogCheck(c.Engine, *table, o.Definition)
				if err != nil {
					// Predicates outside the numeric term grammar, such as
					// neutral text or boolean checks that assessFacts
					// admitted, are described in the expression IR's own
					// rendering when they parse closed.
					// The original facts: the copy's collations are already
					// the "neutral" marker, which has no typed shape.
					text, ok := irCheckDescription(c.Engine, c.Tables[i], o.Definition)
					if !ok {
						return "", fmt.Errorf("check %q on %q: %w", o.Name, table.Name, err)
					}
					o.Definition = text
					continue
				}
				var fields []string
				for _, t := range terms {
					fields = append(fields, dialectFor(c.Engine).QuoteIdentifier(t.column)+" "+t.op+" "+t.number)
				}
				o.Definition = strings.Join(fields, " AND ")
			} else if o.Definition != "CLUSTERED" && o.Definition != "NONCLUSTERED" {
				o.Definition = ""
			}
		}
	}
	raw, err := json.Marshal(struct {
		Version        int
		Engine, Server string
		Tables         []Table
	}{c.Version, c.Engine, c.Profile.Version, copy.Tables})
	if err != nil || len(raw) > maxCatalogBytes {
		return "", fmt.Errorf("model catalog exceeds the supported encoding")
	}
	return string(raw), nil
}
