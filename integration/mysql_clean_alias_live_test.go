//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"os"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/schemaclean"
)

// aliasNamedDatabase is the name of the database a cleanup empties: the alias
// MariaDB's sys schema gives a table in x$ps_digest_95th_percentile_by_avg_us,
// whose definition reads `s1`.`cnt`.
const aliasNamedDatabase = "s1"

// cleanAliasServers are the servers each cleanup test runs on. MySQL finds the
// views that read a database in information_schema.view_table_usage, and
// MariaDB, which has no such table, in the text of each view. dialect is the
// engine a refusal names, the server the connection reached.
var cleanAliasServers = []struct {
	name    string
	engine  dbtarget.Engine
	dialect string
}{
	{name: "MariaDB", engine: dbtarget.MariaDBDevServer, dialect: platform.MariaDB},
	{name: "MySQL", engine: dbtarget.MySQLDevServer, dialect: platform.MySQL},
}

// aliasNamedShadow creates the database s1, holding the table t1, and a
// database whose view reads its own table under the alias s1, as the sys view
// does. It returns the URL ptah connects to s1 with and the other database's
// name. Both databases are dropped when the test ends.
func aliasNamedShadow(c *qt.C, scratch mysqlScratch) (shadowURL, elsewhere string) {
	c.Helper()
	createMySQLDatabase(c, c.Context(), scratch.admin, aliasNamedDatabase)
	c.Cleanup(func() { dropMySQLDatabase(c, context.Background(), scratch.admin, aliasNamedDatabase) })
	_, err := scratch.admin.ExecContext(c.Context(), "CREATE TABLE `s1`.`t1` (id int PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	elsewhere, _ = scratch.builtAs(c, "alias",
		"CREATE TABLE items (id int PRIMARY KEY, cnt int);\nCREATE VIEW reads_items AS SELECT s1.id, s1.cnt FROM items AS s1;\n")
	return asMySQLURL(replaceMySQLDatabaseName(c, scratch.adminURL, aliasNamedDatabase)), elsewhere
}

// cleanDatabase empties the database url names, as a checkpoint resets its
// shadow database.
func cleanDatabase(c *qt.C, url string) error {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), url)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	return conn.SchemaWriter().DropAllTables(c.Context())
}

// A cleanup empties a database whose name another database's view uses as a
// table alias: the view reads `s1`.`id`, a column, and names no object of s1.
func TestCleanEmptiesADatabaseNamedAsAViewAlias_HappyPath(t *testing.T) {
	for _, server := range cleanAliasServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.engine)
			shadowURL, elsewhere := aliasNamedShadow(c, scratch)

			err := cleanDatabase(c, shadowURL)

			c.Assert(err, qt.IsNil)
			c.Assert(mySQLUserObjectCount(c, c.Context(), scratch.admin, aliasNamedDatabase), qt.Equals, 0)
			c.Assert(mySQLTableCount(c, c.Context(), scratch.admin, elsewhere, "reads_items"), qt.Equals, 1)
		})
	}
}

// A cleanup still refuses a database that a view of another database reads,
// and counts that view alone, not the one that uses the database's name as an
// alias. The refusal names the server the connection reached.
func TestCleanRefusesADatabaseAViewOfAnotherDatabaseReads_FailurePath(t *testing.T) {
	for _, server := range cleanAliasServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.engine)
			shadowURL, elsewhere := aliasNamedShadow(c, scratch)
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, elsewhere))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			_, err = conn.ExecContext(c.Context(), "CREATE VIEW reads_shadow AS SELECT id FROM `s1`.`t1`")
			c.Assert(err, qt.IsNil)

			err = cleanDatabase(c, shadowURL)

			c.Assert(err, qt.ErrorMatches, server.dialect+`: refusing to clean database "s1": 1 views from other databases reference it`)
			c.Assert(mySQLTableCount(c, c.Context(), scratch.admin, aliasNamedDatabase, "t1"), qt.Equals, 1)
		})
	}
}

func TestMySQLCleanupRefusesBeforeFirstDrop(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLScratch(c)
	database, target := scratch.builtAs(c, "cleanup_kept", "CREATE TABLE users(id int primary key); CREATE TABLE orders(id int primary key, u int, FOREIGN KEY(u) REFERENCES users(id)); CREATE TABLE aaa(id int); CREATE VIEW v AS SELECT id FROM users;")
	conn, err := dbschema.ConnectToDatabase(t.Context(), target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	plan := schemaclean.PlanFromObjects([]schemaclean.Object{{Name: "aaa", Type: schemaclean.ObjectTypeTable}, {Name: "users", Type: schemaclean.ObjectTypeTable}}, platform.MySQL)
	for _, check := range []func(context.Context, *dbschema.DatabaseConnection, schemaclean.Plan) error{schemaclean.RefuseCollateralDrops, schemaclean.ApplyPlan} {
		err = check(t.Context(), conn, plan)
		c.Assert(err, qt.ErrorMatches, `.*table "orders" depends on users.*view "v" depends on users.*`)
		c.Assert(mySQLTableCount(c, t.Context(), scratch.admin, database, "aaa"), qt.Equals, 1)
	}
}

// A same-name selection applies to s1 alone. Both the kept table and
// the kept view belong to a different database.
func TestMySQLScopedCleanupKeepsExternalDependents(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLDevServer)
	target, elsewhere := aliasNamedShadow(c, scratch)
	conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, elsewhere))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	for _, statement := range []string{
		"CREATE TABLE s1.aaa(id INT PRIMARY KEY)",
		"CREATE TABLE t1(id INT PRIMARY KEY, ref INT, FOREIGN KEY(ref) REFERENCES s1.t1(id))",
		"CREATE VIEW aaa AS SELECT id FROM s1.t1",
	} {
		_, err = conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	for _, mode := range []string{"--dry-run", "--auto-approve"} {
		result := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir(), Env: clirun.WithoutPtahVariables(os.Environ())},
			"schema", "clean", "--url", target, "--include", "aaa", "--include", "t1", mode)
		c.Assert(result.ExitCode, qt.Not(qt.Equals), 0, historyComment(result))
		c.Assert(result.Stderr, qt.Contains, `table "`+elsewhere+`.t1" depends on t1`, historyComment(result))
		c.Assert(result.Stderr, qt.Contains, `view "`+elsewhere+`.aaa" depends on t1`, historyComment(result))
		c.Assert(mySQLTableCount(c, c.Context(), scratch.admin, aliasNamedDatabase, "aaa"), qt.Equals, 1)
		c.Assert(mySQLTableCount(c, c.Context(), scratch.admin, aliasNamedDatabase, "t1"), qt.Equals, 1)
	}
}
