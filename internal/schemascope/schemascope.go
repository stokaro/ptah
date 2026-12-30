// Package schemascope applies Atlas-style schema allow-lists to Ptah schema IRs.
package schemascope

import (
	"context"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/schemaselection"
)

// UniqueNames preserves each decoded schema name and drops duplicates.
func UniqueNames(values []string) []string { return schemaselection.UniqueNames(values) }

// FilterGenerated selects schemas without a default schema.
func FilterGenerated(ctx context.Context, selections selectext.Set, db *schemamodel.Database, schemas []string) (*schemamodel.Database, error) {
	return FilterGeneratedWithDefaultSchema(ctx, selections, db, schemas, "")
}

// FilterGeneratedWithDefaultSchema applies the same projection and dependency checks as schema diff.
func FilterGeneratedWithDefaultSchema(
	ctx context.Context, selections selectext.Set,
	db *schemamodel.Database,
	schemas []string,
	defaultSchema string,
) (*schemamodel.Database, error) {
	if err := validateFilter(ctx, selections); err != nil {
		return nil, err
	}
	if db == nil || len(UniqueNames(schemas)) == 0 {
		return db, nil
	}
	return atlasfilter.ScopeGenerated(db, atlasfilter.Scope{
		Selections: selections, Schemas: schemas, DefaultSchema: defaultSchema,
	})
}

// FilterDatabase selects schemas without a default schema.
func FilterDatabase(ctx context.Context, selections selectext.Set, db *catalog.Database, schemas []string) (*catalog.Database, error) {
	return FilterDatabaseWithDefaultSchema(ctx, selections, db, schemas, "")
}

// FilterDatabaseWithDefaultSchema applies the same projection and dependency checks as schema diff.
func FilterDatabaseWithDefaultSchema(
	ctx context.Context, selections selectext.Set,
	db *catalog.Database,
	schemas []string,
	defaultSchema string,
) (*catalog.Database, error) {
	if err := validateFilter(ctx, selections); err != nil {
		return nil, err
	}
	if db == nil || len(UniqueNames(schemas)) == 0 {
		return db, nil
	}
	return atlasfilter.ScopeDatabase(db, atlasfilter.Scope{
		Selections: selections, Schemas: schemas, DefaultSchema: defaultSchema,
	})
}
