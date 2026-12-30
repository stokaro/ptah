package schemadiff

import (
	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

// keepUndeclaredDatabases withholds removals in a database the document
// does not manage. Withholding only DROP DATABASE would still drop its tables.
func keepUndeclaredDatabases(desired *schemamodel.Database, current *catalog.Database) *schemamodel.Database {
	declared := make(map[string]bool)
	for _, database := range schemaprep.ServerDatabases(desired) {
		declared[database.Name] = true
	}
	scoped := *desired
	for _, database := range current.Schemas {
		if !declared[database.Name] {
			scoped.NotDescribed = scoped.NotDescribed.With(coverage.Object{Kind: coverage.Schema, Name: database.Name, Reason: coverage.OutsideScope, Provenance: coverage.Configured})
		}
	}
	return &scoped
}
