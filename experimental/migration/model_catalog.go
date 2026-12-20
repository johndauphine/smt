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
// own dialect. It refuses unless the predicate parses closed and every
// column it names is a column of the table. column renders each such
// column, so a caller can write bound scratch names or projected names.
func irCheckSQL(engine string, table Table, definition string, column func(string) (string, bool)) (string, bool) {
	definition = strings.TrimSpace(definition)
	if len(definition) > 5 && strings.EqualFold(definition[:5], "CHECK") {
		definition = definition[5:]
	}
	dialect := driver.Canonicalize(engine)
	n := expr.ParseCheck(definition, dialect)
	if n == nil || !expr.Closed(n) {
		return "", false
	}
	columns := make(map[string]expr.ColInfo, len(table.ColumnFacts))
	for _, col := range table.ColumnFacts {
		shape, _ := columnTypedShape(engine, col)
		columns[strings.ToLower(col.Name)] = expr.ColInfo{Boolean: shape.kind == Boolean, Textual: shape.kind == Text}
	}
	unknown := false
	quote := func(name string) string {
		for _, col := range table.ColumnFacts {
			if strings.EqualFold(col.Name, name) {
				if text, ok := column(col.Name); ok {
					return text
				}
				break
			}
		}
		// A reference outside the table, or one with no binding, refuses
		// the whole predicate rather than passing its text through.
		unknown = true
		return ""
	}
	text, err := expr.Render(n, expr.Opts{Target: dialect, Source: dialect, Kind: "check", Columns: columns, QuoteIdent: quote})
	return text, err == nil && !unknown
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
			if shape, ok := columnTypedShape(c.Engine, *col); !ok || shape.kind != Text {
				col.Collation = ""
			} else if shape.neutral {
				// The models see one marker, explained in their instructions,
				// in place of the many non-binary collation names.
				col.Collation = "neutral"
			}
			col.NativeType = native
			if shape, typed := columnTypedShape(c.Engine, table.ColumnFacts[j]); typed && col.HasDefault {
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
			col.Computed = ""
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
					text, ok := irCheckDescription(c.Engine, *table, o.Definition)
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
