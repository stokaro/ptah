package schemacensus

import (
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
)

// settingsProfileFixture declares a profile with every part one takes, so the
// census measures each one.
func settingsProfileFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.FeatureObjects = must.Must(schemaext.NewObjects(must.Must(chprofile.DesiredObject("analyst", &chprofile.Desired{StructName: "T", Definition: chprofile.Definition{
		Inherit:  []string{"default"},
		Settings: []chprofile.Setting{{Name: "max_memory_usage", Value: "10000000000", Min: "1", Max: "20000000000", Writability: chprofile.Const}},
		To:       chschema.RoleSelection{Names: []string{"reader"}},
	}}))))
	db.FeatureCoverage = must.Must(chprofile.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}

// namedCollectionFixture declares a collection with a key of each form: one that
// names its variable, and one that reads the derived one.
func namedCollectionFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.FeatureObjects = must.Must(schemaext.NewObjects(must.Must(chcollection.DesiredObject("source", &chcollection.Desired{StructName: "T", Items: []chcollection.Item{
		{Key: "host"}, {Key: "password", Variable: "PTAH_SECRET_SOURCE", Overridable: new(false)},
	}}))))
	db.FeatureCoverage = must.Must(chcollection.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}
