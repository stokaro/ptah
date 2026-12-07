//go:build integration

package integration_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestSchemaApplyReadsTheDefaultsOfADumpedDatabaseE2E applies the dump of a
// latin1 database to a database that holds utf8mb4, then plans it again. The
// dump is what `mysqldump --databases` writes on MySQL 26.10 and
// `mariadb-dump --databases` on MariaDB 12.3, with the database's defaults
// inside executable comments of its CREATE DATABASE. The apply changes the
// database to latin1, the server reads back latin1, and the second plan is
// empty. With the comments stepped over, the plan read as synced and the
// database kept utf8mb4.
func TestSchemaApplyReadsTheDefaultsOfADumpedDatabaseE2E(t *testing.T) {
	tests := []struct {
		name    string
		engine  dbtarget.Engine
		dump    string
		planned string
	}{
		{
			name: "mysql", engine: dbtarget.MySQLAdmin, dump: dumpOfADatabaseMySQL,
			planned: "ALTER DATABASE `%s` CHARACTER SET latin1;",
		},
		{
			name: "mariadb", engine: dbtarget.MariaDBAdmin, dump: dumpOfADatabaseMariaDB,
			planned: "ALTER DATABASE `%s` CHARACTER SET latin1 COLLATE latin1_swedish_ci;",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.engine)
			name, target := scratch.builtOnOneSession(c, "dumpdb",
				"ALTER DATABASE CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
				"CREATE TABLE t (id int NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB DEFAULT CHARSET=latin1",
			)
			file := quotedTextSchemaFile(c, fmt.Sprintf(test.dump, name))

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, fmt.Sprintf(test.planned, name), historyComment(applied))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			defaults, _ := scratch.databaseDefaults(c, name)
			c.Assert(defaults, qt.Equals, "latin1 latin1_swedish_ci")
		})
	}
}

// dumpOfADatabaseMySQL is what `mysqldump --databases` on MySQL 26.10 writes
// for the database %[1]s of [TestSchemaApplyReadsTheDefaultsOfADumpedDatabaseE2E],
// with the comments, the header and the footer left out.
const dumpOfADatabaseMySQL = "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `%[1]s` /*!40100 DEFAULT CHARACTER SET latin1 */ " +
	"/*!80016 DEFAULT ENCRYPTION='N' */;\n\n" +
	"USE `%[1]s`;\n\n" +
	"DROP TABLE IF EXISTS `t`;\n" +
	"/*!40101 SET @saved_cs_client     = @@character_set_client */;\n" +
	"/*!50503 SET character_set_client = utf8mb4 */;\n" +
	"CREATE TABLE `t` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=latin1;\n" +
	"/*!40101 SET character_set_client = @saved_cs_client */;\n"

// dumpOfADatabaseMariaDB is what `mariadb-dump --databases` on MariaDB 12.3
// writes for the same database.
const dumpOfADatabaseMariaDB = "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `%[1]s` " +
	"/*!40100 DEFAULT CHARACTER SET latin1 COLLATE latin1_swedish_ci */;\n\n" +
	"USE `%[1]s`;\n\n" +
	"DROP TABLE IF EXISTS `t`;\n" +
	"/*!40101 SET @saved_cs_client     = @@character_set_client */;\n" +
	"/*!40101 SET character_set_client = utf8mb4 */;\n" +
	"CREATE TABLE `t` (\n  `id` int(11) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci;\n" +
	"/*!40101 SET character_set_client = @saved_cs_client */;\n"
