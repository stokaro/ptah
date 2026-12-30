package generator

// White-box testing required: the split of owner statements that run outside
// a transaction happens before publication, and the exported generation path
// reads the current schema from a live server.

import (
	"testing"

	"ptah.run/internal/migrationwrite"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/mssqlstorage"
)

var (
	storageFilegroup = mssqlstorage.DesiredFilegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "fg_hot_1", Path: "/data/fg_hot_1.ndf"}}}
	storageFunction  = mssqlstorage.DesiredFunction{Name: "pf", Input: "int", Values: []string{"100"}}
	storageScheme    = mssqlstorage.DesiredScheme{Name: "ps", Function: "pf", Filegroups: []string{"fg_hot", "PRIMARY"}}
)

func sqlServerInfo() catalog.ServerInfo {
	return catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: capability.SQLServer2022()}
}

// A filegroup SQL Server adds only outside a transaction leads in a file of
// its own, and the partition function, the scheme on the filegroup and the
// table follow in the transactional file.
func TestPlanGeneratedMigrationSpecs_LeadsWithTheFilegroup(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{{StructName: "User", Name: "id", Type: "INT", Primary: true}},
	}
	diff := &difftypes.SchemaDiff{FeatureChanges: []schemaext.ChangeRecord{
		{Subject: mssqlstorage.Ref(mssqlstorage.FilegroupKind, "fg_hot"), Value: &mssqlstorage.Change{FilegroupAfter: &storageFilegroup}},
		{Subject: mssqlstorage.Ref(mssqlstorage.FunctionKind, "pf"), Value: &mssqlstorage.Change{FunctionAfter: &storageFunction}},
		{Subject: mssqlstorage.Ref(mssqlstorage.SchemeKind, "ps"), Value: &mssqlstorage.Change{SchemeAfter: &storageScheme}},
	}}
	diff.TablesAdded = difftypes.TableCreationsFor(desired, identifier.ForDialect(platform.SQLServer), "users")

	specs, _, err := planGeneratedMigrationSpecs(t.Context(), must.Must(builtin.New()),
		diff, desired, &catalog.Database{}, sqlServerInfo(), 100, "storage", DiffPolicy{}, migrationwrite.Qualifier{})

	c.Assert(err, qt.IsNil)
	c.Assert(specs, qt.HasLen, 2)
	c.Assert(specs[0].NoTransaction, qt.IsTrue)
	c.Assert(specs[0].UpSQL, qt.Contains, "ALTER DATABASE CURRENT ADD FILEGROUP [fg_hot];")
	c.Assert(specs[0].UpSQL, qt.Not(qt.Contains), "CREATE PARTITION")
	c.Assert(specs[0].DownSQL, qt.Contains, "ALTER DATABASE CURRENT REMOVE FILEGROUP [fg_hot];")
	c.Assert(specs[1].NoTransaction, qt.IsFalse)
	c.Assert(specs[1].UpSQL, qt.Contains, "CREATE PARTITION SCHEME [ps] AS PARTITION [pf] TO ([fg_hot], [PRIMARY]);")
	c.Assert(specs[1].UpSQL, qt.Contains, "CREATE TABLE [users]")
	c.Assert(specs[1].UpSQL, qt.Not(qt.Contains), "ALTER DATABASE")
}

// A filegroup the declaration removes trails the transactional file, where
// the scheme that used it is dropped.
func TestPlanGeneratedMigrationSpecs_TrailsWithTheFilegroupRemoval(t *testing.T) {
	c := qt.New(t)
	held := mssqlstorage.ObservedFilegroup(storageFilegroup)
	scheme := mssqlstorage.ObservedScheme(storageScheme)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{{StructName: "User", Name: "id", Type: "INT", Primary: true}},
	}
	diff := &difftypes.SchemaDiff{FeatureChanges: []schemaext.ChangeRecord{
		{Subject: mssqlstorage.Ref(mssqlstorage.FilegroupKind, "fg_hot"), Value: &mssqlstorage.Change{FilegroupBefore: &held}},
		{Subject: mssqlstorage.Ref(mssqlstorage.SchemeKind, "ps"), Value: &mssqlstorage.Change{SchemeBefore: &scheme}},
	}}
	diff.TablesAdded = difftypes.TableCreationsFor(desired, identifier.ForDialect(platform.SQLServer), "users")

	specs, _, err := planGeneratedMigrationSpecs(t.Context(), must.Must(builtin.New()),
		diff, desired, &catalog.Database{}, sqlServerInfo(), 100, "storage", DiffPolicy{}, migrationwrite.Qualifier{})

	c.Assert(err, qt.IsNil)
	c.Assert(specs, qt.HasLen, 2)
	c.Assert(specs[0].NoTransaction, qt.IsFalse)
	c.Assert(specs[0].UpSQL, qt.Contains, "DROP PARTITION SCHEME [ps];")
	c.Assert(specs[1].NoTransaction, qt.IsTrue)
	c.Assert(specs[1].UpSQL, qt.Contains, "ALTER DATABASE CURRENT REMOVE FILE [fg_hot_1];")
	c.Assert(specs[1].UpSQL, qt.Contains, "ALTER DATABASE CURRENT REMOVE FILEGROUP [fg_hot];")
}
