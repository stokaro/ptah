package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/mssqlplacement"
	"ptah.run/internal/mssqlstorage"
)

func TestSQLServerStorageStatements(t *testing.T) {
	c := qt.New(t)
	db, err := readWithBuiltinOwners(c, `ALTER DATABASE CURRENT ADD FILEGROUP [fg_hot];
ALTER DATABASE CURRENT ADD FILE (NAME = N'fg_1', FILENAME = N'/data/a.ndf') TO FILEGROUP [fg_hot];
ALTER DATABASE CURRENT ADD FILE (NAME = N'fg_2', FILENAME = N'/data/b.ndf') TO FILEGROUP [fg_hot];
CREATE PARTITION FUNCTION [pf_orders] (int) AS RANGE RIGHT FOR VALUES (100, 200);
CREATE PARTITION SCHEME [ps_orders] AS PARTITION [pf_orders] TO ([fg_hot], [fg_hot], [PRIMARY]);`, "sqlserver")
	c.Assert(err, qt.IsNil)
	all, err := db.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	c.Assert(all, qt.HasLen, 3)
	values := make(map[string]any)
	for _, object := range all {
		values[string(object.Value.Kind())] = object.Value
	}
	c.Assert(values[string(mssqlstorage.FilegroupKind)], qt.DeepEquals, &mssqlstorage.DesiredFilegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "fg_1", Path: "/data/a.ndf"}, {Name: "fg_2", Path: "/data/b.ndf"}}})
	c.Assert(values[string(mssqlstorage.FunctionKind)], qt.DeepEquals, &mssqlstorage.DesiredFunction{Name: "pf_orders", Input: "int", Range: "RIGHT", Values: []string{"100", "200"}})
	c.Assert(values[string(mssqlstorage.SchemeKind)], qt.DeepEquals, &mssqlstorage.DesiredScheme{Name: "ps_orders", Function: "pf_orders", Filegroups: []string{"fg_hot", "fg_hot", "PRIMARY"}})
}

func TestSQLServerPlacement(t *testing.T) {
	c := qt.New(t)
	db, err := readWithBuiltinOwners(c, `CREATE TABLE [dbo].[orders]([id] int, CONSTRAINT [PK_orders] PRIMARY KEY CLUSTERED ([id] ASC) WITH (PAD_INDEX=OFF,STATISTICS_NORECOMPUTE=OFF,IGNORE_DUP_KEY=OFF,ALLOW_ROW_LOCKS=ON,ALLOW_PAGE_LOCKS=ON) ON [PRIMARY]) ON [fg_hot];
 CREATE INDEX [sort] ON [dbo].[orders]([id]) ON [ps_orders]([id]);
 CREATE TABLE [other]([id] int) ON [PRIMARY];
 CREATE INDEX [other_i] ON [other]([id]) ON [PRIMARY];`, "sqlserver")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 2)
	c.Assert(db.Indexes, qt.HasLen, 2)
	table, ok, err := mssqlplacement.Of(db.Tables[0].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(ok, qt.IsTrue)
	c.Assert(table, qt.Equals, mssqlplacement.Placement{DataSpace: "fg_hot"})
	index, ok, err := mssqlplacement.Of(db.Indexes[0].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(ok, qt.IsTrue)
	c.Assert(index, qt.Equals, mssqlplacement.Placement{DataSpace: "ps_orders", Column: "id"})
	c.Assert(db.Tables[1].Facets.IsZero(), qt.IsTrue)
	c.Assert(db.Indexes[1].Facets.IsZero(), qt.IsTrue)
}

func TestSQLServerPlacementRefusal(t *testing.T) {
	for _, test := range []struct{ sql, want string }{
		{"CREATE TABLE t(id int,PRIMARY KEY(id) WITH(PAD_INDEX=ON));", "PAD_INDEX"},
		{"CREATE TABLE t(id int,PRIMARY KEY(id) ON [fg_hot]);", "fg_hot"},
		{"ALTER DATABASE CURRENT ADD FILE (NAME=N'x', FILENAME=N'/data/x.ndf') TO FILEGROUP [unknown];", "unknown"},
	} {
		t.Run(test.want, func(t *testing.T) {
			c := qt.New(t)
			_, err := readWithBuiltinOwners(c, test.sql, "sqlserver")
			c.Assert(err, qt.ErrorMatches, "(?s).*"+test.want+".*")
		})
	}
}
