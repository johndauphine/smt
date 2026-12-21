package migration

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
)

// MetadataQuery is implemented by a caller-owned pinned *sql.Conn. The
// reader issues fixed catalog SELECTs only. The caller verifies permissions
// and consistent catalog visibility before using NativeCatalog.
type MetadataQuery interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

type NativeCatalog struct {
	Query              MetadataQuery
	Engine             string
	VisibilityAttested bool
}

type catalogQueries struct {
	environment, tables, columns, objects, blockers string
	settingNames                                    []string
	minimumMajor                                    int
}

func (n NativeCatalog) queries() (catalogQueries, error) {
	if n.Query == nil || !n.VisibilityAttested {
		return catalogQueries{}, fmt.Errorf("metadata visibility has not been attested")
	}
	caps, ok := EngineCapabilities(n.Engine)
	if !ok {
		return catalogQueries{}, fmt.Errorf("unsupported metadata engine")
	}
	switch caps.Engine {
	case "postgres":
		return postgresCatalogQueries, nil
	case "mssql":
		return mssqlCatalogQueries, nil
	default:
		return mysqlCatalogQueries, nil
	}
}

func (n NativeCatalog) Environment(ctx context.Context) (EngineProfile, []Setting, error) {
	q, err := n.queries()
	if err != nil {
		return EngineProfile{}, nil, err
	}
	rows, err := n.Query.QueryContext(ctx, q.environment)
	if err != nil {
		return EngineProfile{}, nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return EngineProfile{}, nil, err
		}
		return EngineProfile{}, nil, fmt.Errorf("missing server environment")
	}
	strs := make([]string, len(q.settingNames)+1)
	fields := make([]any, len(strs))
	for i := range strs {
		fields[i] = &strs[i]
	}
	if err := rows.Scan(fields...); err != nil {
		return EngineProfile{}, nil, err
	}
	majorText := strings.SplitN(strs[0], ".", 2)[0]
	major, err := strconv.Atoi(majorText)
	caps, _ := EngineCapabilities(n.Engine)
	if err != nil || major < q.minimumMajor || (caps.Engine == "mysql" && !supportsMySQLCatalog(strs[0], major)) {
		return EngineProfile{}, nil, fmt.Errorf("server version outside metadata adapter scope")
	}
	profile := EngineProfile{Engine: caps.Engine, Version: strs[0], FoldNames: caps.Engine != "postgres"}
	settings := make([]Setting, 0, len(q.settingNames))
	for i, name := range q.settingNames {
		if strs[i+1] == "" {
			return EngineProfile{}, nil, fmt.Errorf("server setting %q missing", name)
		}
		settings = append(settings, Setting{Name: name, Value: strs[i+1]})
	}
	return profile, settings, rows.Err()
}

func supportsMySQLCatalog(version string, major int) bool {
	if strings.Contains(strings.ToLower(version), "mariadb") {
		return false
	}
	parts := strings.Split(strings.SplitN(version, "-", 2)[0], ".")
	if len(parts) < 3 {
		return false
	}
	minor, minorErr := strconv.Atoi(parts[1])
	patch, patchErr := strconv.Atoi(parts[2])
	return minorErr == nil && patchErr == nil && (major > 8 || minor > 0 || patch >= 16)
}

func (n NativeCatalog) TableNames(ctx context.Context, schema string) ([]string, error) {
	q, err := n.queries()
	if err != nil {
		return nil, err
	}
	rows, err := n.Query.QueryContext(ctx, q.tables, schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if len(names) >= 10000 {
			return nil, fmt.Errorf("schema exceeds catalog enumeration limit")
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

func (n NativeCatalog) Table(ctx context.Context, schema, name string) (Table, []CatalogGap, error) {
	q, err := n.queries()
	if err != nil {
		return Table{}, nil, err
	}
	columns, err := n.readColumns(ctx, q.columns, schema, name)
	if err != nil {
		return Table{}, nil, err
	}
	objects, err := n.readObjects(ctx, q.objects, schema, name)
	if err != nil {
		return Table{}, nil, err
	}
	rows, err := n.Query.QueryContext(ctx, q.blockers, schema, name)
	if err != nil {
		return Table{}, nil, err
	}
	defer rows.Close()
	var gaps []CatalogGap
	for rows.Next() {
		var object, reason string
		if err := rows.Scan(&object, &reason); err != nil {
			return Table{}, nil, err
		}
		if len(gaps) >= maxCatalogObjects {
			return Table{}, nil, fmt.Errorf("table exceeds unsupported-feature evidence limit")
		}
		gaps = append(gaps, CatalogGap{name, object, reason})
	}
	return Table{Name: name, ColumnFacts: columns, Objects: objects}, gaps, rows.Err()
}

func (n NativeCatalog) readColumns(ctx context.Context, query, schema, name string) ([]ColumnFact, error) {
	rows, err := n.Query.QueryContext(ctx, query, schema, name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var columns []ColumnFact
	for rows.Next() {
		var c ColumnFact
		var def, mode, seed, increment, minValue, maxValue, cache sql.NullString
		var cycle bool
		if err := rows.Scan(&c.Name, &c.Ordinal, &c.NativeType, &c.Length, &c.Precision, &c.Scale, &c.TimeScale,
			&c.Nullable, &c.Unsigned, &def, &c.Collation, &c.Computed, &c.StoredComputed,
			&mode, &seed, &increment, &minValue, &maxValue, &cache, &cycle, &c.OnUpdateClock); err != nil {
			return nil, err
		}
		c.Default, c.HasDefault = def.String, def.Valid
		if mode.Valid {
			c.Identity = &IdentityFact{mode.String, seed.String, increment.String, minValue.String, maxValue.String, cache.String, cycle}
		}
		if len(columns) >= maxCatalogColumns {
			return nil, fmt.Errorf("table exceeds catalog column limit")
		}
		columns = append(columns, c)
	}
	return columns, rows.Err()
}

func (n NativeCatalog) readObjects(ctx context.Context, query, schema, name string) ([]CatalogObject, error) {
	rows, err := n.Query.QueryContext(ctx, query, schema, name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var objects []CatalogObject
	for rows.Next() {
		var obj CatalogObject
		var column, refColumn string
		var ordinal int
		var desc bool
		if err := rows.Scan(&obj.Name, &obj.Kind, &ordinal, &column, &desc, &obj.RefSchema, &obj.RefTable, &refColumn,
			&obj.OnUpdate, &obj.OnDelete, &obj.Definition, &obj.Predicate, &obj.Enabled, &obj.Trusted, &obj.Deferrable); err != nil {
			return nil, err
		}
		if len(objects) == 0 || objects[len(objects)-1].Name != obj.Name || objects[len(objects)-1].Kind != obj.Kind {
			if len(objects) >= maxCatalogObjects {
				return nil, fmt.Errorf("table exceeds catalog object limit")
			}
			objects = append(objects, obj)
		}
		object := &objects[len(objects)-1]
		if column != "" {
			if ordinal != len(object.Columns)+1 || len(object.Columns) >= maxCatalogColumns {
				return nil, fmt.Errorf("catalog object has incomplete column ordering")
			}
			object.Columns = append(object.Columns, column)
			object.Desc = append(object.Desc, desc)
		}
		if refColumn != "" {
			object.RefColumns = append(object.RefColumns, refColumn)
		}
	}
	return objects, rows.Err()
}
