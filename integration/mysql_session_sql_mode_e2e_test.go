//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaApplyCreatesObjectsUnderTheModeADumpSetsE2E applies an SQL schema
// file in the shape mysqldump and mariadb-dump write a routine and a trigger:
// the mode each was created under set before it, inside an executable
// comment, and the session's restored after it through a user variable. The
// objects are created under that mode, the server keeps it with them, and the
// next plan is synced. Under it the function clips 200 to its tinyint and the
// trigger 300, from a strict session too. With the SET skipped, the objects
// took the session's mode, strict by default on MySQL 26.10 and MariaDB 12.3,
// and the call failed with Error 1264.
func TestSchemaApplyCreatesObjectsUnderTheModeADumpSetsE2E(t *testing.T) {
	const schema = "CREATE TABLE t (id int PRIMARY KEY, v tinyint);\n" +
		"/*!50003 SET @saved_sql_mode       = @@sql_mode */ ;\n" +
		"/*!50003 SET sql_mode              = 'NO_ENGINE_SUBSTITUTION' */ ;\n" +
		"DELIMITER ;;\n" +
		"CREATE FUNCTION f_loose() RETURNS tinyint\n    DETERMINISTIC\nRETURN 200 ;;\n" +
		"CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW SET NEW.v = 300 ;;\n" +
		"DELIMITER ;\n" +
		"/*!50003 SET sql_mode              = @saved_sql_mode */ ;\n"
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			database, target := scratch.database(c, "dumpmode")
			file := quotedTextSchemaFile(c, schema)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(scratch.objectModes(c, database), qt.DeepEquals,
				[]string{"f_loose=NO_ENGINE_SUBSTITUTION", "t_bi=NO_ENGINE_SUBSTITUTION"})
			c.Assert(scratch.loosenedValues(c, database), qt.DeepEquals, []int{127, 127})
		})
	}
}
