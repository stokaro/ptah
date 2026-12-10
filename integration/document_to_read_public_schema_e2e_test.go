//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestSchemaDiffFromADocumentToTheDatabaseItStates_HappyPath diffs a schema
// file to a database holding exactly what the file states, so the read is the
// desired schema and the file the current one. The server created the
// database's schema public with privileges for PUBLIC that the file leaves to
// it: USAGE on PostgreSQL and YugabyteDB, CREATE and USAGE on CockroachDB. The
// file is read as the database the server builds from it, those privileges
// included, so the diff reports the schemas synced. Without CockroachDB's
// CREATE in that baseline the diff plans `GRANT CREATE ON SCHEMA "public" TO
// PUBLIC` and the same for USAGE (stokaro/ptah#7356).
//
// YugabyteDB installs pg_stat_statements and postgres_fdw in every database,
// and the file is read with them too. Without them in the baseline the diff
// plans `CREATE EXTENSION` for each, and without the comparison leaving a
// version and a comment the file names none of to the server, it plans `ALTER
// EXTENSION ... UPDATE` and `COMMENT ON EXTENSION` for each (stokaro/ptah#7361).
//
// The rows with a routine take a dev database: CockroachDB stores a PL/pgSQL
// body rewritten, and without one the file's body is compared as written with
// the read's rewrite.
func TestSchemaDiffFromADocumentToTheDatabaseItStates_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		engine  dbtarget.Engine
		drop    string
		routine bool
	}{
		{name: "PostgreSQL", engine: dbtarget.PostgreSQL, drop: "DROP DATABASE IF EXISTS %s WITH (FORCE)"},
		{name: "YugabyteDB", engine: dbtarget.YugabyteDB, drop: "DROP DATABASE IF EXISTS %s WITH (FORCE)"},
		{name: "CockroachDB 25.4", engine: dbtarget.CockroachDB25, drop: "DROP DATABASE IF EXISTS %s CASCADE"},
		{name: "the newest CockroachDB", engine: dbtarget.CockroachDB, drop: "DROP DATABASE IF EXISTS %s CASCADE"},
		{
			name: "a routine on CockroachDB 25.4 with a dev database", engine: dbtarget.CockroachDB25,
			drop: "DROP DATABASE IF EXISTS %s CASCADE", routine: true,
		},
		{
			name: "a routine on the newest CockroachDB with a dev database", engine: dbtarget.CockroachDB,
			drop: "DROP DATABASE IF EXISTS %s CASCADE", routine: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements := map[bool][]string{
				false: {"CREATE TABLE items (id INT PRIMARY KEY)"},
				true: {
					"CREATE TABLE items (id INT PRIMARY KEY, touched TIMESTAMPTZ)",
					"CREATE FUNCTION touch() RETURNS TRIGGER LANGUAGE PLpgSQL AS $$ BEGIN NEW.touched := now(); RETURN NEW; END $$",
				},
			}[test.routine]
			database := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), test.drop, renameInPath)
			conn := connectDevDialect(c, database)
			document := ""
			for _, statement := range statements {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
				document += statement + ";\n"
			}
			path := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(path, []byte(document), 0o600), qt.IsNil)
			args := []string{"schema", "diff", "--from", path, "--to", database}
			devArgs := map[bool][]string{true: {"--dev-url", createdDevDialectDatabase(c, dbtarget.URL(c, test.engine),
				test.drop, renameInPath)}}[test.routine]

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, append(args, devArgs...)...)

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stdout, qt.Contains, "Schemas are synced, no changes to be made.")
		})
	}
}

// TestSchemaDiffFromADocumentToAYugabyteDBDatabase_StatedComment is the
// control for the YugabyteDB row above: a file that installs
// pg_stat_statements with a comment of its own is compared on that comment,
// so the diff plans the comment the database holds.
func TestSchemaDiffFromADocumentToAYugabyteDBDatabase_StatedComment(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.YugabyteDB), "DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
	statement := "CREATE TABLE items (id INT PRIMARY KEY)"
	_, err := connectDevDialect(c, database).ExecContext(c.Context(), statement)
	c.Assert(err, qt.IsNil)
	path := filepath.Join(c.TempDir(), "schema.sql")
	document := statement + ";\nCREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA pg_catalog;\n" +
		"COMMENT ON EXTENSION pg_stat_statements IS 'statements';\n"
	c.Assert(os.WriteFile(path, []byte(document), 0o600), qt.IsNil)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", path, "--to", database)

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout, qt.Equals,
		`COMMENT ON EXTENSION "pg_stat_statements" IS 'track planning and execution statistics of all SQL statements executed';`+"\n")
}
