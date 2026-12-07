//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestSchemaComparisonsReadADumpOfViewsAndTriggersE2E compares a database
// holding a trigger and two views, one reading the other, with the dump each
// server writes of it, measured from `mysqldump --routines` on MySQL 26.10
// and `mariadb-dump --routines` on MariaDB 12.3: the trigger and the views
// inside executable comments, each view after a stand-in view and a DROP
// VIEW. `schema apply --dry-run`, `schema compare` and `schema drift` find
// nothing to change. With the comments stepped over, the dump held no trigger
// and no view, and the plan dropped all three.
func TestSchemaComparisonsReadADumpOfViewsAndTriggersE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		dump   string
	}{
		{name: "mysql", engine: dbtarget.MySQLAdmin, dump: dumpOfViewsMySQL},
		{name: "mariadb", engine: dbtarget.MariaDBAdmin, dump: dumpOfViewsMariaDB},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.engine)
			_, target := scratch.builtOnOneSession(c, "dumpviews",
				"CREATE TABLE t (id int NOT NULL, n int DEFAULT NULL, PRIMARY KEY (id)) ENGINE=InnoDB DEFAULT CHARSET=latin1",
				"SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION'",
				"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1",
				"SET SESSION sql_mode = DEFAULT",
				"CREATE VIEW v AS SELECT id, n FROM t WHERE n > 0",
				"CREATE VIEW v2 AS SELECT id FROM v",
			)
			file := quotedTextSchemaFile(c, test.dump)

			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")
			compared := runPtahIn(c, "schema", "compare", "--db-url", target, "--schema-file", file)
			drift := runPtahIn(c, "schema", "drift", "--db-url", target, "--schema-file", file)

			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
			c.Assert(compared.Stdout, qt.Contains, "No schema differences detected.", historyComment(compared))
			c.Assert(drift.ExitCode, qt.Equals, 0, historyComment(drift))
			c.Assert(drift.Stdout, qt.Contains, "No schema drift detected.", historyComment(drift))
		})
	}
}

// dumpOfViewsMySQL is what `mysqldump --routines` on MySQL 26.10 writes for
// the database of [TestSchemaComparisonsReadADumpOfViewsAndTriggersE2E], with
// the comments, the locks and the character set lines left out.
const dumpOfViewsMySQL = "DROP TABLE IF EXISTS `t`;\n" +
	"CREATE TABLE `t` (\n  `id` int NOT NULL,\n  `n` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=latin1;\n" +
	"/*!50003 SET @saved_sql_mode       = @@sql_mode */ ;\n" +
	"/*!50003 SET sql_mode              = 'NO_ENGINE_SUBSTITUTION' */ ;\n" +
	"DELIMITER ;;\n" +
	"/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`localhost`*/ /*!50003 TRIGGER `tr` BEFORE INSERT ON `t` FOR EACH ROW SET NEW.n = 1 */;;\n" +
	"DELIMITER ;\n" +
	"/*!50003 SET sql_mode              = @saved_sql_mode */ ;\n" +
	"DROP TABLE IF EXISTS `v`;\n" +
	"/*!50001 DROP VIEW IF EXISTS `v`*/;\n" +
	"/*!50001 CREATE VIEW `v` AS SELECT \n 1 AS `id`,\n 1 AS `n`*/;\n" +
	"DROP TABLE IF EXISTS `v2`;\n" +
	"/*!50001 DROP VIEW IF EXISTS `v2`*/;\n" +
	"/*!50001 CREATE VIEW `v2` AS SELECT \n 1 AS `id`*/;\n" +
	"/*!50001 DROP VIEW IF EXISTS `v`*/;\n" +
	"/*!50001 CREATE ALGORITHM=UNDEFINED */\n" +
	"/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */\n" +
	"/*!50001 VIEW `v` AS select `t`.`id` AS `id`,`t`.`n` AS `n` from `t` where (`t`.`n` > 0) */;\n" +
	"/*!50001 DROP VIEW IF EXISTS `v2`*/;\n" +
	"/*!50001 CREATE ALGORITHM=UNDEFINED */\n" +
	"/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */\n" +
	"/*!50001 VIEW `v2` AS select `v`.`id` AS `id` from `v` */;\n"

// dumpOfViewsMariaDB is what `mariadb-dump --routines` on MariaDB 12.3
// writes for the same database, cut the same way.
const dumpOfViewsMariaDB = "DROP TABLE IF EXISTS `t`;\n" +
	"CREATE TABLE `t` (\n  `id` int(11) NOT NULL,\n  `n` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci;\n" +
	"/*!50003 SET @saved_sql_mode       = @@sql_mode */ ;\n" +
	"/*!50003 SET sql_mode              = 'NO_ENGINE_SUBSTITUTION' */ ;\n" +
	"DELIMITER ;;\n" +
	"/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`localhost`*/ /*!50003 TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1 \n*/;;\n" +
	"DELIMITER ;\n" +
	"/*!50003 SET sql_mode              = @saved_sql_mode */ ;\n" +
	"DROP TABLE IF EXISTS `v`;\n" +
	"/*!50001 DROP VIEW IF EXISTS `v`*/;\n" +
	"/*!50001 CREATE VIEW `v` AS SELECT\n NULL AS `id`,\n NULL AS `n` */;\n" +
	"DROP TABLE IF EXISTS `v2`;\n" +
	"/*!50001 DROP VIEW IF EXISTS `v2`*/;\n" +
	"/*!50001 CREATE VIEW `v2` AS SELECT\n NULL AS `id` */;\n" +
	"/*!50001 DROP VIEW IF EXISTS `v`*/;\n" +
	"/*!50001 CREATE ALGORITHM=UNDEFINED */\n" +
	"/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */\n" +
	"/*!50001 VIEW `v` AS select `t`.`id` AS `id`,`t`.`n` AS `n` from `t` where `t`.`n` > 0 */;\n" +
	"/*!50001 DROP VIEW IF EXISTS `v2`*/;\n" +
	"/*!50001 CREATE ALGORITHM=UNDEFINED */\n" +
	"/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */\n" +
	"/*!50001 VIEW `v2` AS select `v`.`id` AS `id` from `v` */;\n"
