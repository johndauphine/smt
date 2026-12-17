package migration

import (
	"encoding/json"
	"fmt"
	"strings"
)

// The provider gets typed schema facts, not raw definitions, query text,
// connection details, arbitrary catalog settings, comments or source rows.
func modelDescription(c Catalog) (string, error) {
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
			}
			var err error
			col.NativeType, err = scratchTypeSQL(c.Engine, *col)
			if err != nil {
				return "", err
			}
			if col.HasDefault {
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
			if o.Kind == CheckObject {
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
