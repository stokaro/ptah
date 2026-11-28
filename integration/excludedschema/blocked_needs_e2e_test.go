//go:build integration

package excludedschema_test

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A table whose drop the selection blocks stays whole, so what it needs stays
// too: the table its foreign key references, the database that table is in,
// and the function its trigger runs. The diff withholds each drop and warns
// about it, and the statements it prints run on the server
// (stokaro/ptah#6847). Each run declares v with a new column, so the diff
// holds a statement to replay, and leaves the rest undeclared.

// statementRunner is what a test runs statements on: an *sql.DB or a
// *dbschema.DatabaseConnection.
type statementRunner interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// replay runs each statement of a printed diff on db.
func replay(c *qt.C, db statementRunner, printed string) {
	c.Helper()
	statements := slices.DeleteFunc(strings.Split(printed, ";\n"), func(statement string) bool {
		return strings.TrimSpace(statement) == ""
	})
	c.Assert(statements, qt.Not(qt.HasLen), 0)
	for _, statement := range statements {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
}

// scratchPostgresSchema is an empty schema in the PostgreSQL test database,
// dropped with what it holds when the test ends.
func scratchPostgresSchema(c *qt.C, db statementRunner) string {
	c.Helper()
	schema := fmt.Sprintf("ptah_blocked_needs_%d", time.Now().UnixNano())
	_, err := db.ExecContext(c.Context(), "CREATE SCHEMA "+schema)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := db.ExecContext(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		c.Check(err, qt.IsNil)
	})
	return schema
}

// countOf runs a COUNT query on db.
func countOf(c *qt.C, db *sql.DB, query string, args ...any) int {
	c.Helper()
	var count int
	c.Assert(db.QueryRowContext(c.Context(), query, args...).Scan(&count), qt.IsNil)
	return count
}

func TestMySQLFamilyBlockedTableKeepsTheTableItReferencesE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			admin, database, _ := emptyDatabase(c, engine.admin)
			for _, statement := range []string{
				"CREATE TABLE `%s`.t (id INT NOT NULL PRIMARY KEY)",
				"CREATE TABLE `%[1]s`.u (id INT NOT NULL PRIMARY KEY, c INT, t_id INT, CONSTRAINT fk_ut FOREIGN KEY (t_id) REFERENCES `%[1]s`.t (id))",
				"CREATE TABLE `%s`.v (id INT NOT NULL PRIMARY KEY)",
				"INSERT INTO `%s`.t VALUES (1)",
				"INSERT INTO `%s`.u VALUES (1, 42, 1)",
			} {
				_, err := admin.ExecContext(c.Context(), fmt.Sprintf(statement, database))
				c.Assert(err, qt.IsNil)
			}
			single, err := atlasurl.WithDatabaseName(dbtarget.URL(c, engine.admin), database)
			c.Assert(err, qt.IsNil)
			root := c.TempDir()
			file := writeFile(c, root, "schema.sql", database, "CREATE TABLE v (id INT NOT NULL PRIMARY KEY, w INT);\n")

			result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root},
				"schema", "diff", "--from", single, "--to", file, "--exclude", "u.c")

			c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", result.Stdout, result.Stderr))
			c.Assert(result.Stderr, qt.Contains, `warning: cannot drop table "t": table "u" needs it`)
			c.Assert(result.Stdout, qt.Not(qt.Contains), "DROP")
			conn, err := dbschema.ConnectToDatabase(c.Context(), single)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
			replay(c, conn, result.Stdout)
			c.Assert(countOf(c, admin, "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'v' AND COLUMN_NAME = 'w'",
				database), qt.Equals, 1)
			c.Assert(countOf(c, admin, "SELECT COUNT(*) FROM `"+database+"`.t"), qt.Equals, 1)
		})
	}
}

// On a whole server, the table u references is in another database, which the
// desired state does not declare: dropping that database drops the table, and
// the server refuses it with Error 3730.
func TestMySQLFamilyBlockedTableKeepsTheDatabaseOfATableItReferencesE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			// other is created first so that its drop runs last, after the
			// drop of kept removes the key into it.
			_, other, _ := emptyDatabase(c, engine.admin)
			admin, kept, server := emptyDatabase(c, engine.admin)
			for _, statement := range []string{
				"CREATE TABLE `" + other + "`.t (id INT NOT NULL PRIMARY KEY)",
				"CREATE TABLE `" + kept + "`.u (id INT NOT NULL PRIMARY KEY, c INT, t_id INT, " +
					"CONSTRAINT fk_ut FOREIGN KEY (t_id) REFERENCES `" + other + "`.t (id))",
				"CREATE TABLE `" + kept + "`.v (id INT NOT NULL PRIMARY KEY)",
				"INSERT INTO `" + other + "`.t VALUES (1)",
				"INSERT INTO `" + kept + "`.u VALUES (1, 42, 1)",
			} {
				_, err := admin.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil)
			}
			root := c.TempDir()
			file := writeFile(c, root, "schema.sql", kept,
				"CREATE DATABASE `<database>`;\nCREATE TABLE `<database>`.v (id INT NOT NULL PRIMARY KEY, w INT);\n")

			result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root},
				"schema", "diff", "--from", server, "--to", file, "--schemas", kept+","+other, "--exclude", kept+".u.c")

			c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", result.Stdout, result.Stderr))
			c.Assert(result.Stderr, qt.Contains, fmt.Sprintf(`warning: cannot drop database %q: table "%s.u" needs it`, other, kept))
			c.Assert(result.Stdout, qt.Not(qt.Contains), "DROP")
			replay(c, admin, result.Stdout)
			c.Assert(countOf(c, admin, "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'v' AND COLUMN_NAME = 'w'",
				kept), qt.Equals, 1)
			c.Assert(countOf(c, admin, "SELECT COUNT(*) FROM `"+other+"`.t"), qt.Equals, 1)
		})
	}
}

// On PostgreSQL u references t, and each row gives u one more object it
// needs in the schema the run reads: the function its trigger runs, a domain
// a column has, a sequence a default draws from, and a function a default or
// a check calls. PostgreSQL refuses each of those drops while u stands. The
// diff withholds the drop beside the drop of t, and what it prints runs.
func TestPostgreSQLBlockedTableKeepsWhatItNeedsE2E(t *testing.T) {
	tests := []struct {
		name string
		// before creates the object u needs, after creates what of u needs
		// it once u exists, and columns are u's own; each is formatted with
		// the schema, which columns names as %[1]s, after u's own %[1]s.
		before, columns, after string
		// warning names the object, and kept counts it, formatted with the
		// schema.
		warning, kept string
	}{
		{
			name:    "trigger function",
			before:  "CREATE FUNCTION %s.trgfn() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$",
			after:   "CREATE TRIGGER trg BEFORE INSERT ON %[1]s.u FOR EACH ROW EXECUTE FUNCTION %[1]s.trgfn()",
			warning: `warning: cannot drop function "%[1]s.trgfn": table "%[1]s.u" needs it`,
			kept:    "SELECT COUNT(*) FROM pg_proc WHERE proname = 'trgfn' AND pronamespace = '%s'::regnamespace",
		},
		{
			name:    "domain of a column",
			before:  "CREATE DOMAIN %s.posint AS int CHECK (VALUE > 0)",
			columns: ", d %[1]s.posint",
			warning: `warning: cannot drop domain "%[1]s.posint": table "%[1]s.u" needs it`,
			kept:    "SELECT COUNT(*) FROM pg_type WHERE typname = 'posint' AND typnamespace = '%s'::regnamespace",
		},
		{
			name:    "sequence of a default",
			before:  "CREATE SEQUENCE %s.useq",
			columns: ", s bigint DEFAULT nextval('%[1]s.useq')",
			warning: `warning: cannot drop sequence "%[1]s.useq": table "%[1]s.u" needs it`,
			kept:    "SELECT COUNT(*) FROM pg_class WHERE relname = 'useq' AND relkind = 'S' AND relnamespace = '%s'::regnamespace",
		},
		{
			name:    "function of a default",
			before:  "CREATE FUNCTION %s.dflt() RETURNS int LANGUAGE sql AS 'SELECT 1'",
			columns: ", f int DEFAULT %[1]s.dflt()",
			warning: `warning: cannot drop function "%[1]s.dflt": table "%[1]s.u" needs it`,
			kept:    "SELECT COUNT(*) FROM pg_proc WHERE proname = 'dflt' AND pronamespace = '%s'::regnamespace",
		},
		{
			name:    "function of a check",
			before:  "CREATE FUNCTION %s.pos(x integer) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT x > 0'",
			columns: ", CONSTRAINT u_pos CHECK (%[1]s.pos(id))",
			warning: `warning: cannot drop function "%[1]s.pos": table "%[1]s.u" needs it`,
			kept:    "SELECT COUNT(*) FROM pg_proc WHERE proname = 'pos' AND pronamespace = '%s'::regnamespace",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := dbschema.ConnectToDatabase(c.Context(), dbtarget.URL(c, dbtarget.PostgreSQL))
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { dbschema.CloseAndWarn(db) })
			schema := scratchPostgresSchema(c, db)
			statements := slices.DeleteFunc([]string{
				"CREATE TABLE %s.t (id int PRIMARY KEY)",
				test.before,
				"CREATE TABLE %[1]s.u (id int PRIMARY KEY, c int, t_id int CONSTRAINT fk_ut REFERENCES %[1]s.t (id)" + test.columns + ")",
				"CREATE TABLE %s.v (id int PRIMARY KEY)",
				test.after,
				"INSERT INTO %s.t VALUES (1)",
				"INSERT INTO %s.u (id, c, t_id) VALUES (1, 42, 1)",
			}, func(statement string) bool { return statement == "" })
			for _, statement := range statements {
				_, err := db.ExecContext(c.Context(), fmt.Sprintf(statement, schema))
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			root := c.TempDir()
			file := writeFile(c, root, "schema.sql", schema,
				"CREATE SCHEMA <database>;\nCREATE TABLE <database>.v (id int PRIMARY KEY, w int);\n")

			result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root}, "schema", "diff",
				"--from", dbtarget.URL(c, dbtarget.PostgreSQL), "--to", file, "--schemas", schema, "--exclude", schema+".u.c")

			c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", result.Stdout, result.Stderr))
			c.Assert(result.Stderr, qt.Contains, fmt.Sprintf(`warning: cannot drop table "%[1]s.t": table "%[1]s.u" needs it`, schema))
			c.Assert(result.Stderr, qt.Contains, fmt.Sprintf(test.warning, schema))
			c.Assert(result.Stdout, qt.Not(qt.Contains), "DROP")
			replay(c, db, result.Stdout)
			c.Assert(rowValue(c, db, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = '"+schema+
				"' AND table_name = 'v' AND column_name = 'w'"), qt.Equals, 1)
			c.Assert(rowValue(c, db, "SELECT COUNT(*) FROM "+schema+".t"), qt.Equals, 1)
			c.Assert(rowValue(c, db, fmt.Sprintf(test.kept, schema)), qt.Equals, 1)
		})
	}
}

// PostgreSQL keeps the quoted "Fn" apart from fn, and a name inside a string
// constant calls nothing. u's default calls "Fn" and another default holds the
// text of a call of lit, so the diff keeps "Fn" and drops fn and lit, and what
// it prints runs: matched without regard to case, or inside the string, the
// call would keep fn and lit as well.
func TestPostgreSQLBlockedTableKeepsOnlyTheFunctionItsDefaultCallsE2E(t *testing.T) {
	c := qt.New(t)
	db, err := dbschema.ConnectToDatabase(c.Context(), dbtarget.URL(c, dbtarget.PostgreSQL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(db) })
	schema := scratchPostgresSchema(c, db)
	for _, statement := range []string{
		`CREATE FUNCTION %s."Fn"() RETURNS int LANGUAGE sql AS 'SELECT 1'`,
		`CREATE FUNCTION %s.fn() RETURNS int LANGUAGE sql AS 'SELECT 2'`,
		`CREATE FUNCTION %s.lit() RETURNS int LANGUAGE sql AS 'SELECT 3'`,
		`CREATE TABLE %[1]s.u (id int PRIMARY KEY, c int, q int DEFAULT %[1]s."Fn"(), l text DEFAULT 'call %[1]s.lit() later')`,
		`CREATE TABLE %s.v (id int PRIMARY KEY)`,
		`INSERT INTO %s.u (id, c) VALUES (1, 42)`,
	} {
		_, err := db.ExecContext(c.Context(), fmt.Sprintf(statement, schema))
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	root := c.TempDir()
	file := writeFile(c, root, "schema.sql", schema,
		"CREATE SCHEMA <database>;\nCREATE TABLE <database>.v (id int PRIMARY KEY, w int);\n")

	result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root}, "schema", "diff",
		"--from", dbtarget.URL(c, dbtarget.PostgreSQL), "--to", file, "--schemas", schema, "--exclude", schema+".u.c")

	c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", result.Stdout, result.Stderr))
	c.Assert(result.Stderr, qt.Contains, fmt.Sprintf(`warning: cannot drop function "%[1]s.Fn": table "%[1]s.u" needs it`, schema))
	replay(c, db, result.Stdout)
	functions := "SELECT COUNT(*) FROM pg_proc WHERE proname = '%s' AND pronamespace = '" + schema + "'::regnamespace"
	c.Assert(rowValue(c, db, fmt.Sprintf(functions, "Fn")), qt.Equals, 1)
	c.Assert(rowValue(c, db, fmt.Sprintf(functions, "fn")), qt.Equals, 0)
	c.Assert(rowValue(c, db, fmt.Sprintf(functions, "lit")), qt.Equals, 0)
	c.Assert(rowValue(c, db, "SELECT COUNT(*) FROM "+schema+".u"), qt.Equals, 1)
}

// expressionNeed is an object the blocked u needs that no column names: a
// function an expression of u calls, or a type a domain of u needs.
type expressionNeed struct {
	name string
	// before creates what u needs, columns are u's own, and after creates
	// what of u needs it once u exists. Each is formatted with the schema.
	before  []string
	columns string
	after   string
	// warnings name the objects u needs, and kept counts the deepest one
	// in the schema, formatted with the schema.
	warnings []string
	kept     string
}

// routineCount counts the routines called name in the schema it is formatted
// with.
func routineCount(name string) string {
	return "SELECT COUNT(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace " +
		"WHERE n.nspname = '%[1]s' AND p.proname = '" + name + "'"
}

// expressionNeeds are the needs only a server's dependency records give.
// PostgreSQL 18 refuses each drop the diff would print without them:
// `cannot drop function idxfn(integer) because other objects depend on it`
// for the function of an expression index, a partial-index predicate, a
// policy or a domain's check, and `cannot drop type d1 because other objects
// depend on it` for the base of a domain u's column has.
var expressionNeeds = []expressionNeed{
	{
		name:     "function of an expression index",
		before:   []string{"CREATE FUNCTION %s.idxfn(i int) RETURNS int IMMUTABLE LANGUAGE sql AS 'SELECT i + 1'"},
		after:    "CREATE INDEX u_idx ON %[1]s.u ((%[1]s.idxfn(c)))",
		warnings: []string{`warning: cannot drop function "%[1]s.idxfn": table "%[1]s.u" needs it`},
		kept:     routineCount("idxfn"),
	},
	{
		name:     "function of a partial-index predicate",
		before:   []string{"CREATE FUNCTION %s.predfn(i int) RETURNS boolean IMMUTABLE LANGUAGE sql AS 'SELECT i > 0'"},
		after:    "CREATE INDEX u_pidx ON %[1]s.u (c) WHERE %[1]s.predfn(c)",
		warnings: []string{`warning: cannot drop function "%[1]s.predfn": table "%[1]s.u" needs it`},
		kept:     routineCount("predfn"),
	},
	{
		name:     "function of a policy",
		before:   []string{"CREATE FUNCTION %s.polfn() RETURNS boolean STABLE LANGUAGE sql AS 'SELECT true'"},
		after:    "CREATE POLICY u_pol ON %[1]s.u USING (%[1]s.polfn())",
		warnings: []string{`warning: cannot drop function "%[1]s.polfn": table "%[1]s.u" needs it`},
		kept:     routineCount("polfn"),
	},
	{
		name: "function of a domain's check",
		before: []string{
			"CREATE FUNCTION %s.domchk(i int) RETURNS boolean IMMUTABLE LANGUAGE sql AS 'SELECT i > 0'",
			"CREATE DOMAIN %[1]s.d3 AS int CHECK (%[1]s.domchk(VALUE))",
		},
		columns: ", d %[1]s.d3",
		warnings: []string{
			`warning: cannot drop domain "%[1]s.d3": table "%[1]s.u" needs it`,
			`warning: cannot drop function "%[1]s.domchk": table "%[1]s.u" needs it`,
		},
		kept: routineCount("domchk"),
	},
	{
		name:    "base of a domain",
		before:  []string{"CREATE DOMAIN %s.d1 AS int", "CREATE DOMAIN %[1]s.d2 AS %[1]s.d1"},
		columns: ", d %[1]s.d2",
		warnings: []string{
			`warning: cannot drop domain "%[1]s.d2": table "%[1]s.u" needs it`,
			`warning: cannot drop domain "%[1]s.d1": table "%[1]s.u" needs it`,
		},
		kept: "SELECT COUNT(*) FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = '%[1]s' AND t.typname = 'd1'",
	},
}

// expressionNeedEngines are the engines each need is asked of. PostgreSQL and
// YugabyteDB record every need in pg_depend; CockroachDB records none of them
// and has no domains, so its read finds the functions by the names its index
// and policy expressions call.
var expressionNeedEngines = []struct {
	name   string
	engine dbtarget.Engine
	needs  []expressionNeed
}{
	{name: "PostgreSQL", engine: dbtarget.PostgreSQL, needs: expressionNeeds},
	{name: "YugabyteDB", engine: dbtarget.YugabyteDB, needs: expressionNeeds},
	{name: "CockroachDB", engine: dbtarget.CockroachDB, needs: expressionNeeds[:3]},
}

// TestPostgreSQLFamilyBlockedTableKeepsWhatItsExpressionsNeedE2E gives the
// blocked u one more object it needs per row, one no column of u names, and
// diffs the schema: the diff withholds the drop, warns about it, and what it
// prints runs. The object is still there after the replay.
func TestPostgreSQLFamilyBlockedTableKeepsWhatItsExpressionsNeedE2E(t *testing.T) {
	for _, engine := range expressionNeedEngines {
		for _, need := range engine.needs {
			t.Run(engine.name+"/"+need.name, func(t *testing.T) {
				c := qt.New(t)
				server := dbtarget.URL(c, engine.engine)
				db, err := dbschema.ConnectToDatabase(c.Context(), server)
				c.Assert(err, qt.IsNil)
				c.Cleanup(func() { dbschema.CloseAndWarn(db) })
				schema := scratchPostgresSchema(c, db)
				statements := slices.Concat(
					[]string{"CREATE TABLE %s.t (id int PRIMARY KEY)"},
					need.before,
					[]string{
						"CREATE TABLE %[1]s.u (id int PRIMARY KEY, c int, t_id int CONSTRAINT fk_ut REFERENCES %[1]s.t (id)" + need.columns + ")",
						"CREATE TABLE %s.v (id int PRIMARY KEY)",
						need.after,
						"INSERT INTO %s.t VALUES (1)",
						"INSERT INTO %s.u (id, c, t_id) VALUES (1, 42, 1)",
					},
				)
				for _, statement := range slices.DeleteFunc(statements, func(statement string) bool { return statement == "" }) {
					_, err := db.ExecContext(c.Context(), fmt.Sprintf(statement, schema))
					c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
				}
				root := c.TempDir()
				file := writeFile(c, root, "schema.sql", schema,
					"CREATE SCHEMA <database>;\nCREATE TABLE <database>.v (id int PRIMARY KEY, w int);\n")

				result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root}, "schema", "diff",
					"--from", server, "--to", file, "--schemas", schema, "--exclude", schema+".u.c")

				c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", result.Stdout, result.Stderr))
				for _, warning := range need.warnings {
					c.Assert(result.Stderr, qt.Contains, fmt.Sprintf(warning, schema))
				}
				c.Assert(result.Stdout, qt.Not(qt.Contains), "DROP")
				replay(c, db, result.Stdout)
				c.Assert(rowValue(c, db, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = '"+schema+
					"' AND table_name = 'v' AND column_name = 'w'"), qt.Equals, 1)
				c.Assert(rowValue(c, db, fmt.Sprintf(need.kept, schema)), qt.Equals, 1)
			})
		}
	}
}
