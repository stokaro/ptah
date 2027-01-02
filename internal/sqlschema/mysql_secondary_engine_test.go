package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// SHOW CREATE TABLE prints a table's partitioning in a version guard behind its
// last option, which is the secondary engine where the table has one. The guard
// ends the engine's name and is read as the option it holds.
func TestRead_MySQLSecondaryEngineBeforeAVersionGuard(t *testing.T) {
	c := qt.New(t)
	const printed = "CREATE TABLE `t` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB SECONDARY_ENGINE=rapid\n" +
		"/*!50100 PARTITION BY HASH (`id`)\nPARTITIONS 4 */;"

	db, _, err := sqlschema.ReadWith(c.Context(), []byte(printed), "mysql", nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	engine, _, err := mysqlsecondary.Engine(db.Tables[0].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(engine, qt.Equals, "rapid")
	partition, _, err := schemaext.FacetAs[*mysqlschema.DesiredPartition](db.Tables[0].Facets, mysqlschema.PartitionKind)
	c.Assert(err, qt.IsNil)
	c.Assert(partition, qt.DeepEquals, &mysqlschema.DesiredPartition{Method: "HASH", Expr: "`id`", Count: 4})
}

// In a document that names no target the guard is a comment, and partitioning
// in one is refused rather than lost behind the secondary engine too.
func TestRead_MySQLSecondaryEngineBeforeAVersionGuard_FailurePath(t *testing.T) {
	c := qt.New(t)

	_, _, err := sqlschema.ReadWith(c.Context(), []byte("CREATE TABLE t (id int PRIMARY KEY) SECONDARY_ENGINE=rapid /*!50100 PARTITION BY HASH (id) */;"), "", nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()})

	c.Assert(err, qt.ErrorMatches, ".*PARTITION BY in a version guard of a SQL document that names no target.*")
}
