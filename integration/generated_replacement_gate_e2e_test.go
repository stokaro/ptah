//go:build integration

package integration_test

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// generatedChange is a change between two declared schemas.
type generatedChange struct {
	name string
	// url opens a scratch database for the row.
	url           func(c *qt.C) string
	before, after string
}

// answers are what the commands that rate a planned change say about it: the
// exit code of `migrations generate --check-destructive`, whether the prompt of
// `schema apply` calls the plan destructive, and the exit code of
// `migrations up` over the generated file.
type answers struct {
	generate, up int
	prompt       bool
}

// answersOn applies the first schema and asks every command about the second.
func answersOn(c *qt.C, change generatedChange) answers {
	c.Helper()
	url, dir := change.url(c), c.TempDir()
	before, after := writeDeclaredSchema(c, change.before), writeDeclaredSchema(c, change.after)
	ptah := func(stdin string, args ...string) clirun.Result {
		return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Stdin: stdin}, args...)
	}
	created := ptah("", "schema", "apply", "--db-url", url, "--schema-file", before, "--auto-approve")
	c.Assert(created.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", created.Stdout, created.Stderr))

	checked := ptah("", "migrations", "generate", "--db-url", url, "--schema-file", after, "--migrations-dir", c.TempDir(), "--check-destructive")
	asked := ptah("no\n", "schema", "apply", "--db-url", url, "--schema-file", after)
	c.Assert(asked.Stdout, qt.Contains, "Schema apply canceled.", qt.Commentf("stderr:\n%s", asked.Stderr))
	written := ptah("", "migrations", "generate", "--db-url", url, "--schema-file", after, "--migrations-dir", dir)
	c.Assert(written.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", written.Stdout, written.Stderr))
	files, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1, qt.Commentf("stdout:\n%s", written.Stdout))
	ran := ptah("", "migrations", "up", "--db-url", url, "--migrations-dir", dir)

	c.Logf("%s\nup: %s", readText(c, files[0]), ran.Stderr)
	return answers{generate: checked.ExitCode, up: ran.ExitCode, prompt: strings.Contains(asked.Stdout, "Plan rating: destructive")}
}

// TestGeneratedReplacement_LosesNothingE2E covers objects that store no
// rows and a SQLite rebuild that copies every row and column. The plan
// preserves the data, and up runs the file without --allow-destructive.
func TestGeneratedReplacement_LosesNothingE2E(t *testing.T) {
	const (
		users   = "CREATE TABLE users (id INT NOT NULL PRIMARY KEY, kind VARCHAR(20));\n"
		events  = "CREATE TABLE events (id Int32, kind String) ENGINE = MergeTree ORDER BY id;\n"
		secured = "ALTER TABLE users ENABLE ROW LEVEL SECURITY;\n"
		tracked = "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;\n"
	)
	for _, change := range []generatedChange{
		{name: "PostgreSQL: a view with another column", url: postgresScratch,
			before: users + "CREATE VIEW v AS SELECT id FROM users;\n", after: users + "CREATE VIEW v AS SELECT kind FROM users;\n"},
		{name: "PostgreSQL: a function with another result", url: postgresScratch,
			before: "CREATE FUNCTION g() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n",
			after:  "CREATE FUNCTION g() RETURNS text LANGUAGE sql AS $$ SELECT 'a'::text $$;\n"},
		{name: "PostgreSQL: a trigger of another event", url: postgresScratch,
			before: users + tracked + "CREATE TRIGGER t BEFORE INSERT ON users FOR EACH ROW EXECUTE FUNCTION f();\n",
			after:  users + tracked + "CREATE TRIGGER t BEFORE UPDATE ON users FOR EACH ROW EXECUTE FUNCTION f();\n"},
		{name: "PostgreSQL: a policy made restrictive", url: postgresScratch,
			before: users + secured + "CREATE POLICY p ON users USING (id > 0);\n",
			after:  users + secured + "CREATE POLICY p ON users AS RESTRICTIVE USING (id > 0);\n"},
		{name: "PostgreSQL: a publication in another membership form", url: postgresScratch,
			before: users + "CREATE PUBLICATION feed FOR TABLE users;\n", after: users + "CREATE PUBLICATION feed FOR ALL TABLES;\n"},
		{name: "PostgreSQL: a domain over another type", url: postgresScratch,
			before: "CREATE DOMAIN qty AS int;\n", after: "CREATE DOMAIN qty AS bigint;\n"},
		{name: "MySQL: a trigger with another body", url: mysqlGuardScratch(dbtarget.MySQLAdmin),
			before: users + "CREATE TRIGGER t BEFORE INSERT ON users FOR EACH ROW SET NEW.kind = 'a';\n",
			after:  users + "CREATE TRIGGER t BEFORE INSERT ON users FOR EACH ROW SET NEW.kind = 'b';\n"},
		{name: "MySQL: a procedure with another body", url: mysqlGuardScratch(dbtarget.MySQLAdmin),
			before: users + "CREATE PROCEDURE p() SELECT 1;\n", after: users + "CREATE PROCEDURE p() SELECT 2;\n"},
		{name: "SQL Server: a synonym of another table", url: sqlServerScratch,
			before: users + "CREATE TABLE people (id INT NOT NULL PRIMARY KEY);\nCREATE SYNONYM sy FOR dbo.users;\n",
			after:  users + "CREATE TABLE people (id INT NOT NULL PRIMARY KEY);\nCREATE SYNONYM sy FOR dbo.people;\n"},
		{name: "ClickHouse: a materialized view that writes to a table", url: clickHouseScratchURL,
			before: events + "CREATE TABLE tgt (id Int32) ENGINE = MergeTree ORDER BY id;\nCREATE MATERIALIZED VIEW mv TO tgt AS SELECT id FROM events;\n",
			after:  events + "CREATE TABLE tgt (id Int32) ENGINE = MergeTree ORDER BY id;\nCREATE MATERIALIZED VIEW mv TO tgt AS SELECT id FROM events WHERE id > 1;\n"},
		{name: "SQLite: a table built again for a foreign key", url: sqliteScratchURL,
			before: users + "CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, u INT);\n",
			after:  users + "CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, u INT REFERENCES users (id));\n"},
		{name: "SQLite: a view with another column", url: sqliteScratchURL,
			before: users + "CREATE VIEW v AS SELECT id FROM users;\n", after: users + "CREATE VIEW v AS SELECT kind FROM users;\n"},
		{name: "SQLite: a trigger with another body", url: sqliteScratchURL,
			before: users + "CREATE TRIGGER t AFTER INSERT ON users BEGIN SELECT 1; END;\n",
			after:  users + "CREATE TRIGGER t AFTER INSERT ON users BEGIN SELECT 2; END;\n"},
	} {
		t.Run(change.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(answersOn(c, change), qt.Equals, answers{})
		})
	}
}

// TestGeneratedReplacement_LosesDataE2E is the control: the change takes away
// something the created object starts without, and every command says so.
func TestGeneratedReplacement_LosesDataE2E(t *testing.T) {
	const users = "CREATE TABLE users (id INT NOT NULL PRIMARY KEY, kind VARCHAR(20));\n"
	for _, change := range []generatedChange{
		{name: "PostgreSQL: a view is gone", url: postgresScratch, before: users + "CREATE VIEW v AS SELECT id FROM users;\n", after: users},
		{name: "PostgreSQL: a materialized view with other rows", url: postgresScratch,
			before: users + "CREATE MATERIALIZED VIEW mv AS SELECT id FROM users;\n", after: users + "CREATE MATERIALIZED VIEW mv AS SELECT kind FROM users;\n"},
		{name: "SQLite: a foreign key rebuild omits a column", url: sqliteScratchURL,
			before: users + "CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, u INT, legacy TEXT);\n",
			after:  users + "CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, u INT REFERENCES users (id));\n"},
		{name: "MySQL: a column is gone", url: mysqlGuardScratch(dbtarget.MySQLAdmin), before: users, after: "CREATE TABLE users (id INT NOT NULL PRIMARY KEY);\n"},
		{name: "SQL Server: a synonym is gone", url: sqlServerScratch, before: users + "CREATE SYNONYM sy FOR dbo.users;\n", after: users},
		{name: "PostgreSQL: an enum without one of its values", url: postgresScratch,
			before: "CREATE TYPE mood AS ENUM ('sad', 'glad');\nCREATE TABLE users (m mood);\n",
			after:  "CREATE TYPE mood AS ENUM ('sad');\nCREATE TABLE users (m mood);\n"},
		{name: "ClickHouse: a column is gone", url: clickHouseScratchURL,
			before: "CREATE TABLE events (id Int32, kind String) ENGINE = MergeTree ORDER BY id;\n",
			after:  "CREATE TABLE events (id Int32) ENGINE = MergeTree ORDER BY id;\n"},
	} {
		t.Run(change.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(answersOn(c, change), qt.Equals, answers{generate: 2, up: 2, prompt: true})
		})
	}
}

// TestGeneratedReplacement_TheComparisonKnowsMoreE2E changes what the generated
// file does not state: the comparison knows the old definition, and the file
// holds only the new one. The commands that plan call the change destructive,
// and `up` runs the file.
func TestGeneratedReplacement_TheComparisonKnowsMoreE2E(t *testing.T) {
	const (
		users   = "CREATE TABLE users (id INT NOT NULL PRIMARY KEY, kind VARCHAR(20));\n"
		secured = "ALTER TABLE users ENABLE ROW LEVEL SECURITY;\n"
		linked  = users + "CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, u INT%s);\n"
	)
	for _, change := range []generatedChange{
		{name: "PostgreSQL: a policy with another condition", url: postgresScratch,
			before: users + secured + "CREATE POLICY p ON users USING (id > 0);\n", after: users + secured + "CREATE POLICY p ON users USING (id > 1);\n"},
		{name: "PostgreSQL: a narrower column", url: postgresScratch,
			before: users, after: "CREATE TABLE users (id INT NOT NULL PRIMARY KEY, kind VARCHAR(5));\n"},
		{name: "MySQL: a column that takes NULL", url: mysqlGuardScratch(dbtarget.MySQLAdmin),
			before: "CREATE TABLE users (id INT NOT NULL PRIMARY KEY, kind VARCHAR(20) NOT NULL);\n", after: users},
		{name: "MySQL: a foreign key with another action", url: mysqlGuardScratch(dbtarget.MySQLAdmin),
			before: fmt.Sprintf(linked, ", CONSTRAINT fk FOREIGN KEY (u) REFERENCES users (id)"),
			after:  fmt.Sprintf(linked, ", CONSTRAINT fk FOREIGN KEY (u) REFERENCES users (id) ON DELETE CASCADE")},
	} {
		t.Run(change.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(answersOn(c, change), qt.Equals, answers{generate: 2, up: 0, prompt: true})
		})
	}
}

// TestGeneratedReplacement_AKeyPutBackE2E changes the columns of a primary key.
// One ALTER TABLE keeps a key throughout, so the SQL file can run. Both
// commands with access to the comparison see that (a, b) allows duplicate
// values of a and report the loss of the original uniqueness guarantee.
func TestGeneratedReplacement_AKeyPutBackE2E(t *testing.T) {
	c := qt.New(t)
	c.Assert(answersOn(c, generatedChange{
		url:    mysqlGuardScratch(dbtarget.MySQLAdmin),
		before: "CREATE TABLE t (a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a));\n",
		after:  "CREATE TABLE t (a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a, b));\n",
	}), qt.Equals, answers{generate: 2, up: 0, prompt: true})
}
