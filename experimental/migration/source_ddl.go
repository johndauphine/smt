package migration

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// MaxSourceDDLBytes bounds a source script before it is read or parsed.
const MaxSourceDDLBytes = maxScriptBytes

// ValidateSourceDDL checks the entire operator-provided source script without
// opening a database. It never authorizes a model candidate for execution.
func ValidateSourceDDL(engine, sql string) error {
	_, err := parseSourceDDL(engine, sql)
	return err
}

func sourceIdentifier(name string) bool {
	if len(name) == 0 || len(name) > 63 || !ddlLetter(name[0]) {
		return false
	}
	for i := 1; i < len(name); i++ {
		if !ddlLetter(name[i]) && !ddlDigit(name[i]) {
			return false
		}
	}
	return true
}

func parseSourceDDL(engine, sql string) (parsedDDL, error) {
	if dialectFor(engine) == nil {
		return parsedDDL{}, fmt.Errorf("unsupported source engine")
	}
	tokens, err := lexDDL(engine, sql, true)
	if err != nil {
		return parsedDDL{}, err
	}
	p := scratchParser{engine: engine, tokens: tokens, sourceFile: true,
		result: parsedDDL{tables: make(map[string]*ddlTable), createAt: make(map[int]string)}}
	if err := p.parseStatements(); err != nil {
		return parsedDDL{}, err
	}
	if len(p.result.tables) == 0 || len(p.result.tables) > maxCatalogTables {
		return parsedDDL{}, fmt.Errorf("expected a bounded set of source tables")
	}
	if engine == "mysql" && !allowedMySQLProgram(p.result) {
		return parsedDDL{}, fmt.Errorf("MySQL source requires inline declarations with stable table identities")
	}
	var names []string
	seen := make(map[string]bool)
	for i := range p.result.spans {
		name := p.result.createAt[i]
		if name == "" {
			continue
		}
		folded := strings.ToLower(name)
		t := p.result.tables[name]
		if seen[folded] || (engine == "postgres" && slices.Contains(postgresTypeNames, folded)) ||
			len(t.columns) == 0 || len(t.columns) > maxCatalogColumns || len(t.objects) > maxCatalogObjects {
			return parsedDDL{}, fmt.Errorf("ambiguous or unsupported source table declaration at statement %d", i+1)
		}
		seen[folded] = true
		names = append(names, name)
	}
	order, err := dependencyOrder(names, func(n string) []string { return p.result.tables[n].dependencies })
	if err != nil {
		return parsedDDL{}, err
	}
	p.result.order = order
	return p.result, nil
}

// Only Plan can construct this reader, after validating the routes and
// requiring an attested pair. A supplied file has no live metadata connection.
type ddlCatalogReader struct {
	runner *nativeScratch
	sql    string
}

func (r ddlCatalogReader) ReadCatalog(ctx context.Context) (catalog Catalog, err error) {
	slot := r.runner.source
	engine := slot.trust.Resource.Engine
	program, err := parseSourceDDL(engine, r.sql)
	if err != nil {
		return Catalog{}, err
	}
	session, err := r.runner.lease(ctx, slot)
	if err != nil {
		return Catalog{}, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if e := session.Close(cleanup); e != nil {
			catalog = Catalog{}
			err = &RunError{StageCleanup, "source_ddl_cleanup_unconfirmed"}
		}
	}()
	build, err := session.installProgram(ctx, r.sql, program)
	if err != nil {
		return Catalog{}, err
	}
	if build.Fidelity == BuildRejected {
		return Catalog{}, &RunError{StageReference, "source_ddl_rejected"}
	}
	read, cancel := session.operationContext(ctx)
	defer cancel()
	reader := ScopedCatalog{
		Metadata: NativeCatalog{Query: session.builder.Conn, Engine: engine, VisibilityAttested: true},
		Schema:   slot.trust.Namespace, Provenance: "source_ddl_sha256:" + sha(r.sql),
	}
	catalog, err = reader.ReadCatalog(read)
	if err != nil {
		return Catalog{}, err
	}
	if len(catalog.Tables) != len(program.tables) || catalog.Profile.Version != slot.trust.Version {
		return Catalog{}, fmt.Errorf("source DDL inventory or version changed")
	}
	for _, table := range catalog.Tables {
		created := program.tables[table.Name]
		if created == nil || len(created.columns) != len(table.Columns) {
			return Catalog{}, fmt.Errorf("source table binding changed")
		}
		for _, col := range table.Columns {
			if !created.columns[col] {
				return Catalog{}, fmt.Errorf("source column binding changed")
			}
		}
	}
	return catalog, nil
}
