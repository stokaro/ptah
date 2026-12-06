//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// sharedNameFile writes schema to a file of its own and returns the arguments
// of a `ptah schema apply` of it to database, followed by extra.
func sharedNameFile(c *qt.C, database, schema string, extra ...string) []string {
	c.Helper()
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
	return append([]string{"schema", "apply", "--db-url", database, "--schema-file", file}, extra...)
}

// guardedOverAnotherKind are schema files whose second statement is guarded by
// IF NOT EXISTS and names an object of another kind the server keeps in the
// tables' namespace. The server skips it and keeps the first object; server
// creates the scratch database the file is applied to, read is what the
// catalog holds under the name, and want is its answer.
var guardedOverAnotherKind = []struct {
	name   string
	server func(c *qt.C) string
	schema string
	read   string
	want   string
}{
	{
		name: "MySQL: a table after a view", server: mysqlGuardScratch(dbtarget.MySQLAdmin),
		schema: "CREATE VIEW t AS SELECT 1 AS x;\nCREATE TABLE IF NOT EXISTS t (id int);\n",
		read:   "SELECT table_type FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 't'",
		want:   "VIEW",
	},
	{
		name: "MariaDB: a sequence after a table", server: mysqlGuardScratch(dbtarget.MariaDBAdmin),
		schema: "CREATE TABLE s (id int);\nCREATE SEQUENCE IF NOT EXISTS s;\n",
		read:   "SELECT table_type FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 's'",
		want:   "BASE TABLE",
	},
	{
		name: "ClickHouse: a table after a view", server: clickHouseScratchURL,
		schema: "CREATE VIEW v AS SELECT 1 AS x;\nCREATE TABLE IF NOT EXISTS v (id Int32) ENGINE = MergeTree ORDER BY id;\n",
		read:   "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'v'",
		want:   "View",
	},
	{
		name: "Oracle: a table after a view", server: oracleGuardScratch,
		schema: "CREATE VIEW v AS SELECT 1 AS x FROM dual;\nCREATE TABLE IF NOT EXISTS v (id NUMBER);\n",
		read:   "SELECT object_type FROM user_objects WHERE object_name = 'V'",
		want:   "VIEW",
	},
	{
		name: "SQLite: a table after a view", server: sqliteScratchURL,
		schema: "CREATE VIEW v AS SELECT 1 AS x;\nCREATE TABLE IF NOT EXISTS v (id int);\n",
		read:   "SELECT type FROM sqlite_master WHERE name = 'v'",
		want:   "view",
	},
}

// mysqlGuardScratch creates an empty database on engine and returns the URL
// ptah connects to it with.
func mysqlGuardScratch(engine dbtarget.Engine) func(c *qt.C) string {
	return func(c *qt.C) string {
		c.Helper()
		_, url := newMySQLFamilyScratch(c, engine).database(c, "guard")
		return url
	}
}

// oracleGuardScratch is a scratch Oracle account and the URL that signs in as it.
func oracleGuardScratch(c *qt.C) string {
	c.Helper()
	return oracleDevDatabase(c).url
}

// TestApplySkipsAGuardedCreateOverAnotherKindE2E applies each file twice and
// reads the object the server holds under the name. Read as two objects, the
// plan created the first and then failed on the second, which the server
// refuses without the guard.
func TestApplySkipsAGuardedCreateOverAnotherKindE2E(t *testing.T) {
	for _, test := range guardedOverAnotherKind {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := test.server(c)

			applied := runPtahIn(c, sharedNameFile(c, database, test.schema, "--auto-approve")...)
			again := runPtahIn(c, sharedNameFile(c, database, test.schema, "--auto-approve")...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
			c.Assert(catalogReadBack(c, database, []string{test.read}), qt.DeepEquals, [][]string{{test.want}})
		})
	}
}

// clickHouseReplacedTable creates a table and replaces it with a view of its
// name, which ClickHouse 26.11 runs: the table and its rows go to
// system.dropped_tables and the view holds the name.
const clickHouseReplacedTable = "CREATE TABLE r1 (id Int32) ENGINE = MergeTree ORDER BY id;\n" +
	"CREATE OR REPLACE VIEW r1 AS SELECT 1 AS x;\n"

// TestApplyReplacesAClickHouseTableWithAViewE2E applies the file to an empty
// database twice and reads what holds the name. Read as a table and a view,
// the plan created the table and then failed on the view with
// TABLE_ALREADY_EXISTS.
func TestApplyReplacesAClickHouseTableWithAViewE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)

	applied := runPtahIn(c, sharedNameFile(c, database, clickHouseReplacedTable, "--auto-approve")...)
	again := runPtahIn(c, sharedNameFile(c, database, clickHouseReplacedTable, "--auto-approve")...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	reads := []string{"SELECT concat(name, ' ', engine) FROM system.tables WHERE database = currentDatabase() AND name NOT LIKE 'ptah%'"}
	c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{{"r1 View"}})
}

// TestApplyDropsTheClickHouseTableAViewReplacesE2E plans the file against a
// database that holds the table with rows. The plan drops the table in a
// statement of its own, and a dry run leaves the table and its rows in place.
func TestApplyDropsTheClickHouseTableAViewReplacesE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, database)
	for _, statement := range []string{
		"CREATE TABLE r1 (id Int32) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO r1 VALUES (1), (2), (3)",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}

	planned := runPtahIn(c, sharedNameFile(c, database, clickHouseReplacedTable, "--dry-run")...)

	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Matches, "(?s).*DROP TABLE `r1`.*CREATE VIEW `r1`.*", historyComment(planned))
	c.Assert(catalogReadBack(c, database, []string{"SELECT toString(count()) FROM r1"}), qt.DeepEquals, [][]string{{"3"}})
}

// foldedNamesSchema declares a table and a view whose names differ only in
// case. MySQL 26.10 under lower_case_table_names 1 refuses the view with Error
// 1050, and under 0 creates both.
const foldedNamesSchema = "CREATE TABLE t (id int);\nCREATE VIEW T AS SELECT 1 AS x;\n"

// TestApplyRefusesNamesAFoldingServerTakesForOneE2E applies the file to a
// server that folds names, where the read refuses it before any statement
// runs, and to one that keeps them apart, which holds both objects after.
func TestApplyRefusesNamesAFoldingServerTakesForOneE2E(t *testing.T) {
	c := qt.New(t)
	foldedServer := newMySQLFamilyScratch(c, dbtarget.MySQLFoldedServer)
	apartServer := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	folded, foldedURL := foldedServer.database(c, "fold")
	apart, apartURL := apartServer.database(c, "fold")

	refused := runPtahIn(c, sharedNameFile(c, foldedURL, foldedNamesSchema, "--auto-approve")...)
	applied := runPtahIn(c, sharedNameFile(c, apartURL, foldedNamesSchema, "--auto-approve")...)

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, `view "T" in the default schema takes the name of table "t"`, historyComment(refused))
	c.Assert(sharedNameObjects(c, foldedServer, folded), qt.DeepEquals, []string(nil))
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(sharedNameObjects(c, apartServer, apart), qt.DeepEquals, []string{"T VIEW", "t BASE TABLE"})
}

// sharedNameObjects is each table and view of database on server, as `<name>
// <type>`, in byte order. Ptah's own tables are left out.
func sharedNameObjects(c *qt.C, server mysqlScratch, database string) []string {
	c.Helper()
	rows, err := server.admin.QueryContext(c.Context(),
		"SELECT CONCAT(TABLE_NAME, ' ', TABLE_TYPE) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME NOT LIKE 'ptah%'",
		database)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var held []string
	for rows.Next() {
		var object string
		c.Assert(rows.Scan(&object), qt.IsNil)
		held = append(held, object)
	}
	c.Assert(rows.Err(), qt.IsNil)
	slices.Sort(held)
	return held
}

// TestApplyConvergesOnABatchedSQLServerViewE2E applies, twice, a SQL Server
// file whose batches end with GO and no semicolon, as SQL Server's tools write
// them, and reads the view back. The client sends each batch without its GO
// line; read with the separator in its body, the view never matched the body
// the server stores, and every apply created it again.
func TestApplyConvergesOnABatchedSQLServerViewE2E(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", replaceSQLServerDatabase)
	schema := "CREATE TABLE t (id int)\nGO\nCREATE VIEW v AS SELECT id FROM t\nGO\n"

	applied := runPtahIn(c, sharedNameFile(c, target, schema, "--auto-approve")...)
	again := runPtahIn(c, sharedNameFile(c, target, schema, "--auto-approve")...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	c.Assert(catalogReadBack(c, target, []string{"SELECT name FROM sys.views"}), qt.DeepEquals, [][]string{{"v"}})
}

// oracleGuardedBesideAnotherName are files whose second statement is guarded by
// IF NOT EXISTS and names an object Oracle Free 23.26 keeps apart from the
// first: a quoted name in another case that is a keyword, starts with an
// underscore or holds a space. seed creates both objects, and want is what the
// catalog holds, as `<name> <type>` in byte order.
var oracleGuardedBesideAnotherName = []struct {
	name   string
	seed   []string
	schema string
	want   []string
}{
	{
		name:   "a table after a view, the keyword Comment in another case",
		seed:   []string{`CREATE VIEW "Comment" AS SELECT 1 AS x FROM dual`, `CREATE TABLE "COMMENT" (y NUMBER)`},
		schema: "CREATE VIEW \"Comment\" AS SELECT 1 AS x FROM dual;\nCREATE TABLE IF NOT EXISTS \"COMMENT\" (y NUMBER);\n",
		want:   []string{"COMMENT TABLE", "Comment VIEW"},
	},
	{
		name:   "a table after a view, a leading underscore in another case",
		seed:   []string{`CREATE VIEW "_a" AS SELECT 1 AS x FROM dual`, `CREATE TABLE "_A" (y NUMBER)`},
		schema: "CREATE VIEW \"_a\" AS SELECT 1 AS x FROM dual;\nCREATE TABLE IF NOT EXISTS \"_A\" (y NUMBER);\n",
		want:   []string{"_A TABLE", "_a VIEW"},
	},
	{
		name:   "a table after a view, a space in another case",
		seed:   []string{`CREATE VIEW "a b" AS SELECT 1 AS x FROM dual`, `CREATE TABLE "A B" (y NUMBER)`},
		schema: "CREATE VIEW \"a b\" AS SELECT 1 AS x FROM dual;\nCREATE TABLE IF NOT EXISTS \"A B\" (y NUMBER);\n",
		want:   []string{"A B TABLE", "a b VIEW"},
	},
}

// TestApplyKeepsAGuardedOracleTableBesideAnotherNameE2E plans each file over
// an account that holds both objects. The file declares both, so the plan is
// empty. Taken for one name, the guarded table was skipped, and the plan
// dropped it with `DROP TABLE ... PURGE`.
func TestApplyKeepsAGuardedOracleTableBesideAnotherNameE2E(t *testing.T) {
	for _, test := range oracleGuardedBesideAnotherName {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := oracleDevDatabase(c)
			for _, statement := range test.seed {
				_, err := database.conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			planned := runPtahIn(c, sharedNameFile(c, database.url, test.schema, "--dry-run")...)

			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
			reads := []string{"SELECT object_name || ' ' || object_type FROM user_objects " +
				"WHERE object_type IN ('TABLE', 'VIEW') AND object_name NOT LIKE 'PTAH%' ORDER BY object_name"}
			c.Assert(catalogReadBack(c, database.url, reads), qt.DeepEquals, [][]string{test.want})
		})
	}
}

// TestApplyKeepsAGuardedTableAFoldingServerKeepsApartE2E plans a file over a
// database that holds a view Ა (U+1C90) and a table ა (U+10D0), which MySQL
// 26.10 under lower_case_table_names 1 keeps apart. The file declares both, the
// table under IF NOT EXISTS, so the plan is empty. Taken for one name under a
// fold wider than the server's, the table was skipped, and the plan dropped
// it.
func TestApplyKeepsAGuardedTableAFoldingServerKeepsApartE2E(t *testing.T) {
	c := qt.New(t)
	server := newMySQLFamilyScratch(c, dbtarget.MySQLFoldedServer)
	database, url := server.database(c, "fold")
	for _, statement := range []string{"CREATE VIEW `%s`.`Ა` AS SELECT 1 AS x", "CREATE TABLE `%s`.`ა` (id int)"} {
		_, err := server.admin.ExecContext(c.Context(), fmt.Sprintf(statement, database))
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}

	planned := runPtahIn(c, sharedNameFile(c, url, "CREATE VIEW Ა AS SELECT 1 AS x;\nCREATE TABLE IF NOT EXISTS ა (id int);\n", "--dry-run")...)

	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
	c.Assert(sharedNameObjects(c, server, database), qt.DeepEquals, []string{"ა BASE TABLE", "Ა VIEW"})
}
