package schemacensus

import (
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgobjects"
	"ptah.run/internal/pgsettings"
)

func roleAccessFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.Roles = []schemamodel.Role{{
		StructName: "App", Name: "app", Login: true, BypassRLS: true,
		ConnectionLimit: new(int64(8)), ValidUntil: "2032-01-01T00:00:00Z", Dialects: []string{"postgres"},
	}}
	return db
}

func postgresSettingsFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t", Facets: must.Must(schemaext.NewFacets(
		&pgsettings.Setting{Class: pgsettings.Access, Value: "heap"},
		&pgsettings.Setting{Class: pgsettings.Storage, Parameters: []string{"fillfactor=75"}},
	))})
	db.FeatureCoverage = must.Must(pgsettings.Coverage(schemaext.Desired))
	return db
}

func postgresReplicaFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t", Facets: must.Must(schemaext.NewFacets(
		&pgsettings.Setting{Class: pgsettings.Replica, Value: "USING INDEX", Index: "t_unique"},
	))})
	db.Indexes = []schemamodel.Index{{StructName: "T", Name: "t_unique", TableName: "t", Fields: []string{"id"}, Unique: true}}
	db.FeatureCoverage = must.Must(pgsettings.Coverage(schemaext.Desired))
	return db
}

func postgresObjectFixture(definitions ...pgobjects.Definition) schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	objects := make([]schemaext.Object, len(definitions))
	for i := range definitions {
		objects[i] = must.Must(definitions[i].Object())
	}
	db.FeatureObjects = must.Must(schemaext.NewObjects(objects...))
	db.FeatureCoverage = must.Must(pgobjects.Coverage(schemaext.Desired))
	return db
}

func foreignTableFixture() schemamodel.Database {
	return postgresObjectFixture(
		pgobjects.Definition{Class: pgobjects.Server, Name: "warehouse", Wrapper: "postgres_fdw", Options: []string{"dbname=warehouse"}},
		pgobjects.Definition{Class: pgobjects.Foreign, Schema: "reports", Name: "events", Server: "warehouse", Columns: []pgobjects.Column{{Name: "id", Type: "bigint", Required: true}}},
	)
}

func castFixture() schemamodel.Database {
	return postgresObjectFixture(pgobjects.Definition{Class: pgobjects.Cast, Name: "text", Target: "varchar", Method: "INOUT", Mode: "ASSIGNMENT"})
}

func eventTriggerFixture() schemamodel.Database {
	return postgresObjectFixture(pgobjects.Definition{Class: pgobjects.Trigger, Name: "watch_ddl", Event: "ddl_command_end", Function: "watch_event", Tags: []string{"CREATE TABLE"}, Mode: "ENABLE ALWAYS"})
}
