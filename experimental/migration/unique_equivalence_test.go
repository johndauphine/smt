package migration

import "testing"

// TestUniqueConstraintMatchesUniqueIndex pins the owner's phase 5
// decision: the deterministic renderer writes a unique constraint as a
// unique index of the same name, and the scratch comparison accepts that
// (the live CRM SQL Server runs stopped on target_catalog_differs before).
// A unique index on other columns, or a plain index, still differs.
func TestUniqueConstraintMatchesUniqueIndex(t *testing.T) {
	for _, engine := range []string{"postgres", "mssql", "mysql"} {
		c := neutralCommerce(engine, "source")
		profile := c.Profile
		profile.Namespace = ""
		names, err := FreezeNames(c, profile, nil)
		if err != nil {
			t.Fatal(err)
		}
		unique := -1
		for i, obj := range c.Tables[0].Objects {
			if obj.Kind == UniqueObject {
				unique = i
			}
		}
		if unique < 0 {
			t.Fatalf("%s: fixture has no unique constraint", engine)
		}
		// The read-back as the renderer builds it: the same object as a
		// unique index (MySQL and SQL Server report no clustering for it).
		readBack := func(kind ObjectKind, columns []string) Catalog {
			back := cloneCatalog(c)
			obj := &back.Tables[0].Objects[unique]
			obj.Kind, obj.Columns, obj.Definition = kind, columns, c.Tables[0].Objects[unique].Definition
			return back
		}
		original := c.Tables[0].Objects[unique].Columns
		if build, err := compareScratchCatalog(c, readBack(UniqueIndexObject, original), names, false, nil); err != nil || build.Fidelity != FidelityPass {
			t.Errorf("%s: unique index for a unique constraint: %+v %v", engine, build, err)
		}
		if build, err := compareScratchCatalog(c, readBack(IndexObject, original), names, false, nil); err == nil && build.Fidelity == FidelityPass {
			t.Errorf("%s: a plain index passed for a unique constraint", engine)
		}
		other := []string{c.Tables[0].ColumnFacts[2].Name}
		if build, err := compareScratchCatalog(c, readBack(UniqueIndexObject, other), names, false, nil); err == nil && build.Fidelity == FidelityPass {
			t.Errorf("%s: a unique index on other columns passed", engine)
		}
	}
}
