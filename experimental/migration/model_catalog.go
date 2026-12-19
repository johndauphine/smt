package migration

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/johndauphine/smt/internal/ddl/gaps"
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

func describeForModel(c Catalog, admitted map[hybridSite]bool) (string, error) {
	if c.Version == 0 {
		return c.Description, nil
	} // explicit scripted library input
	copy := cloneCatalog(c)
	for i := range copy.Tables {
		table := &copy.Tables[i]
		for j := range table.ColumnFacts {
			col := &table.ColumnFacts[j]
			if shape, ok := columnTypedShape(c.Engine, *col); !ok || shape.kind != Text {
				col.Collation = ""
			} else if shape.neutral {
				// The models see one marker, explained in their instructions,
				// in place of the many non-binary collation names.
				col.Collation = "neutral"
			}
			var err error
			col.NativeType, err = scratchTypeSQL(c.Engine, *col)
			if err != nil {
				return "", err
			}
			if shape, typed := columnTypedShape(c.Engine, table.ColumnFacts[j]); typed && col.HasDefault {
				class, ok := typedDefault(c.Engine, shape, col.Default)
				if !ok {
					return "", fmt.Errorf("typed default is outside the literal and clock scope")
				}
				if col.Default, err = typedDefaultSQL(c.Engine, shape, class); err != nil {
					return "", err
				}
			} else if col.HasDefault && admitted[hybridSite{gaps.Default, table.Name, col.Name}] {
				col.Default = strings.TrimSpace(col.Default)
			} else if col.HasDefault {
				col.Default, err = normalizeDefault(c.Engine, col.Default)
				if err != nil {
					return "", err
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
					return "", err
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
