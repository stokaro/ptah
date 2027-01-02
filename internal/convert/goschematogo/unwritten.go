package goschematogo

import (
	"fmt"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
)

// refuseUnwrittenDeclarations runs before converting keys and columns. A
// generated period, for example, would otherwise become ordinary columns
// and lose the table's history when a new database loads the annotations.
func refuseUnwrittenDeclarations(db *schemamodel.Database) error {
	unsupported := func(kind, name string) error {
		return fmt.Errorf("%w: Go annotations cannot represent %s %q. Use SQL to describe it", ptaherr.ErrUnsupportedFeature, kind, name)
	}
	for _, table := range db.Tables {
		if len(table.Projections) > 0 || table.ProjectionsStated {
			return unsupported("projections on table", table.QualifiedName())
		}
		if table.AssumptionsStated && len(table.Assumptions) == 0 {
			return unsupported("the empty set of ASSUME constraints stated on table", table.QualifiedName())
		}
		if table.Mode == nil {
			continue
		}
		switch {
		case table.Mode.Period != nil:
			return unsupported("PERIOD FOR SYSTEM_TIME on table", table.QualifiedName())
		case table.Mode.Graph != "":
			return unsupported("graph table", table.QualifiedName())
		case table.Mode.MemoryOptimized:
			return unsupported("memory-optimized table", table.QualifiedName())
		}
	}
	for _, role := range db.Roles {
		if role.DatabaseUser {
			return unsupported("database user", role.Name)
		}
	}
	switch {
	case len(db.DefinedTypes) > 0:
		return unsupported("SQL Server type", db.DefinedTypes[0].Name)
	case len(db.FullTextCatalogs) > 0:
		return unsupported("full-text catalog", db.FullTextCatalogs[0].Name)
	case len(db.FullTextIndexes) > 0:
		return unsupported("full-text index on table", db.FullTextIndexes[0].Table)
	case len(db.Dictionaries) > 0:
		return unsupported("dictionary", db.Dictionaries[0].Name)
	}
	return nil
}
