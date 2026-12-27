package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlschema"
)

// mysqlDumpViews is the part of `mysqldump --routines` on MySQL 26.10 that
// writes a trigger and two views, as measured, with the comments, locks and
// character set lines left out.
const mysqlDumpViews = "CREATE TABLE `t` (\n  `id` int NOT NULL,\n  `n` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n" +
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

// mariadbDumpViews is the same part of `mariadb-dump --routines` on MariaDB
// 12.3, which writes NULL in the stand-in views and the trigger's names
// unquoted.
const mariadbDumpViews = "CREATE TABLE `t` (\n  `id` int(11) NOT NULL,\n  `n` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n" +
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

// TestRead_MySQLDumpStatements_HappyPath reads the triggers and views a dump
// writes inside executable comments as the server runs them: the stand-in
// view is dropped by the DROP VIEW after it, and the view that follows is
// the one the schema holds. Stepped over as comments, they were missing, and
// a plan dropped them from the database the dump was taken from.
func TestRead_MySQLDumpStatements_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		dialect      string
		sql          string
		wantViews    []string
		wantTriggers []string
	}{
		{name: "mysqldump", dialect: "mysql", sql: mysqlDumpViews,
			wantViews: []string{
				"v: select `t`.`id` AS `id`,`t`.`n` AS `n` from `t` where (`t`.`n` > 0)",
				"v2: select `v`.`id` AS `id` from `v`",
			},
			wantTriggers: []string{"tr: SET NEW.n = 1 (NO_ENGINE_SUBSTITUTION)"}},
		{name: "mariadb-dump", dialect: "mariadb", sql: mariadbDumpViews,
			wantViews: []string{
				"v: select `t`.`id` AS `id`,`t`.`n` AS `n` from `t` where `t`.`n` > 0",
				"v2: select `v`.`id` AS `id` from `v`",
			},
			wantTriggers: []string{"tr: SET NEW.n = 1 (NO_ENGINE_SUBSTITUTION)"}},
		{name: "the clauses written out", dialect: "mysql",
			sql: "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
				"CREATE DEFINER=`root`@`%` TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1;\n" +
				"CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY INVOKER VIEW v AS SELECT id FROM t;\n" +
				"CREATE DEFINER=`root`@`%` VIEW v2 AS SELECT id FROM v;\n",
			wantViews:    []string{"v: SELECT id FROM t", "v2: SELECT id FROM v"},
			wantTriggers: []string{"tr: SET NEW.n = 1 (none)"}},
		{name: "a gated statement that is neither stays stepped over", dialect: "mysql",
			sql: "CREATE TABLE t (id int PRIMARY KEY, n int);\n/*!40000 ALTER TABLE `t` DISABLE KEYS */;\n"},
		{name: "quoted definer and comment before the trigger body", dialect: "mysql",
			sql: "CREATE TABLE t (id int PRIMARY KEY, n int);\nDELIMITER ;;\n" +
				"/*!50003 CREATE*/ /*!50017 DEFINER=`app owner`@`local host`*/ " +
				"/*!50003 TRIGGER tr BEFORE INSERT ON t FOR EACH ROW /* audit */ SET NEW.n = 1 */;;\nDELIMITER ;\n",
			wantTriggers: []string{"tr: SET NEW.n = 1 (none)"}},
		{name: "string holding a comment end in a native MariaDB dump", dialect: "mariadb",
			sql: "CREATE TABLE t (id int PRIMARY KEY, n varchar(32));\nDELIMITER ;;\n" +
				"/*M!50003 CREATE DEFINER=`app owner`@`local host` TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.n = '*/5' */;;\n" +
				"DELIMITER ;\n",
			wantTriggers: []string{"tr: SET NEW.n = '*/5' (none)"}},
		{name: "quoted view definer", dialect: "mysql",
			sql: "CREATE TABLE t (id int PRIMARY KEY);\n/*!50001 CREATE ALGORITHM=UNDEFINED */ " +
				"/*!50013 DEFINER=`app owner`@`local host` SQL SECURITY INVOKER */ /*!50001 VIEW v AS SELECT id FROM t */;",
			wantViews: []string{"v: SELECT id FROM t"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(viewBodies(database), qt.DeepEquals, test.wantViews)
			c.Assert(triggerBodies(database), qt.DeepEquals, test.wantTriggers)
		})
	}
}

// TestRead_MySQLDumpStatements_FailurePath refuses a view or a trigger a dump
// writes that the reader cannot read as the server runs it, rather than
// leave it out.
func TestRead_MySQLDumpStatements_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantIs  error
		wantErr string
	}{
		{name: "a gate on a version the reader cannot tell",
			sql:     "CREATE TABLE t (id int PRIMARY KEY, n int);\n/*!80000 CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1 */;\n",
			wantIs:  parser.ErrUnreadGatedStatement,
			wantErr: `(?s).*the executable comments define a TRIGGER "tr" whose definition or server version cannot be resolved.*`},
		{name: "an unknown gate split ahead of the object",
			sql: "CREATE TABLE t (id int);\n/*!80030 CREATE*/ /*!50017 DEFINER=`app owner`@`localhost`*/ " +
				"/*!50003 TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.id = 1 */;\n",
			wantIs: parser.ErrUnreadGatedStatement, wantErr: `(?s).*executable comments define a TRIGGER.*`},
		{name: "an unread routine split over several comments",
			sql:    "/*!50003 CREATE*/ /*!50020 DEFINER=`app owner`@`localhost`*/ /*!50003 PROCEDURE p() SELECT 1 */;",
			wantIs: parser.ErrUnreadGatedStatement, wantErr: `(?s).*executable comments define a PROCEDURE.*`},
		{name: "an algorithm the model cannot keep",
			sql:     "CREATE TABLE t (id int PRIMARY KEY);\nCREATE ALGORITHM=MERGE VIEW v AS SELECT id FROM t;\n",
			wantIs:  ptaherr.ErrUnsupportedFeature,
			wantErr: `(?s).*a view with ALGORITHM=MERGE: the schema model keeps no view algorithm.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), "mysql")

			c.Assert(err, qt.ErrorIs, test.wantIs)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Views, qt.HasLen, 0)
			c.Assert(database.Triggers, qt.HasLen, 0)
		})
	}
}

// viewBodies answers each view of database as `name: body`.
func viewBodies(database schemamodel.Database) []string {
	var views []string
	for _, view := range database.Views {
		views = append(views, view.Name+": "+view.Body)
	}
	return views
}

// triggerBodies answers each trigger of database as `name: body (mode)`.
func triggerBodies(database schemamodel.Database) []string {
	var triggers []string
	for _, trigger := range database.Triggers {
		triggers = append(triggers, trigger.Name+": "+trigger.Body+" ("+modeText(trigger.SQLMode)+")")
	}
	return triggers
}
