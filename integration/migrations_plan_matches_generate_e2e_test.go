//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/clirun"
)

// planMatchesGenerateHeld is the database both commands plan against: a table
// the desired schema changes, an index it drops, and a table it removes.
const planMatchesGenerateHeld = `CREATE TABLE accounts (id int PRIMARY KEY, email text);
CREATE INDEX accounts_email ON accounts (email);
CREATE TABLE old (id int PRIMARY KEY);
`

// planMatchesGenerateDesired changes every object the held database names
// and adds objects that refer to each other by bare names: a column of a
// declared type, a foreign key, an index and a comment.
const planMatchesGenerateDesired = `CREATE TYPE mood AS ENUM ('a', 'b');
CREATE TABLE accounts (id int PRIMARY KEY, email text NOT NULL, m mood);
CREATE TABLE docs (id int PRIMARY KEY, owner int REFERENCES accounts (id), body text);
CREATE INDEX docs_owner ON docs (owner);
COMMENT ON TABLE docs IS 'documents';
`

// TestMigrationsPlanPrintsTheGeneratedUpFileE2E runs the shipped binary's
// `migrations plan` and `migrations generate` against one PostgreSQL database
// with the same desired schema, and holds the statements plan prints equal to
// the statements of the up file generate writes. Generate names every object
// by its schema, the connection's current schema included, so the file means
// the same thing under any search_path; a plan that printed bare names would
// preview SQL that changes another schema when run elsewhere
// (stokaro/ptah#7269). A URL that pins search_path is a row of its own: a
// connection scoped to one schema reads its objects with bare names unless the
// read asks for the schema, and only placement plus that request qualify them.
func TestMigrationsPlanPrintsTheGeneratedUpFileE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := postgresScratchDevURL(c, "ptah_plan_matches_generate")
	held := writeDeclaredSchema(c, planMatchesGenerateHeld)
	desired := writeDeclaredSchema(c, planMatchesGenerateDesired)
	applied := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"schema", "apply", "--db-url", adminURL, "--schema-file", held, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))

	for _, row := range []struct {
		name string
		url  string
	}{
		{name: "a URL that pins no search_path", url: adminURL},
		{name: "a URL that pins search_path", url: withSearchPath(c, adminURL, "public")},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()

			plan := clirun.Run(c, clirun.Ptah, clirun.Options{},
				"migrations", "plan", "--db-url", row.url, "--schema-file", desired)
			generated := clirun.Run(c, clirun.Ptah, clirun.Options{},
				"migrations", "generate", "--db-url", row.url, "--schema-file", desired, "--migrations-dir", dir, "--name", "change")

			c.Assert(plan.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", plan.Stdout, plan.Stderr))
			c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
			up := readText(c, migrationFile(c, dir, "*_change.up.sql"))
			c.Assert(plannedStatements(c, plan.Stdout), qt.DeepEquals, sqlStatements(up), qt.Commentf("plan:\n%s\nup file:\n%s", plan.Stdout, up))
			c.Assert(up, qt.Contains, `DROP TABLE "public"."old";`)
			c.Assert(up, qt.Contains, `REFERENCES "public"."accounts"`)
		})
	}
}

// planMatchesGenerateGrantedEntities declares the role a MySQL test creates,
// the table it grants on, and one of the two privileges the database holds on
// the table. The role's name is the one argument.
const planMatchesGenerateGrantedEntities = `package entities

//ptah:schema:role name="%[1]s" dialects="mysql"
type Reader struct{}

//ptah:schema:table name="items"
type Item struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
}

//ptah:schema:grant role="%[1]s" privilege="SELECT" on_table="items" dialects="mysql"
type ItemsRead struct{}
`

// TestMigrationsPlanPrintsTheGeneratedGrantsE2E runs the shipped binary's
// `migrations plan` and `migrations generate` against one MySQL database whose
// role holds a privilege on the whole database and one on a table that the
// desired schema does not declare, and holds the statements plan prints equal
// to the statements of the up file generate writes. The read reports both
// grants with the database's name; the file names the database a statement
// runs in, `ON *` and the bare table, so it applies to a database of another
// name, and the plan has to print that too (stokaro/ptah#7273).
func TestMigrationsPlanPrintsTheGeneratedGrantsE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLScratch(c)
	role := fmt.Sprintf("ptah_rdr_%d", time.Now().UnixNano())
	_, err := scratch.admin.ExecContext(c.Context(), "CREATE ROLE "+role)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := scratch.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
		c.Check(err, qt.IsNil)
	})
	_, target := scratch.builtAs(c, "plan_grants", "CREATE TABLE items (id int PRIMARY KEY);\n"+
		"GRANT SELECT, INSERT ON items TO "+role+";\nGRANT SELECT ON * TO "+role+";\n")
	root := filepath.Join(c.TempDir(), "entities")
	c.Assert(os.MkdirAll(root, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "models.go"), fmt.Appendf(nil, planMatchesGenerateGrantedEntities, role), 0o600), qt.IsNil)
	dir := c.TempDir()

	plan := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", target, "--root-dir", root)
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"migrations", "generate", "--db-url", target, "--root-dir", root, "--migrations-dir", dir, "--name", "revoke")

	c.Assert(plan.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", plan.Stdout, plan.Stderr))
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	up := readText(c, migrationFile(c, dir, "*_revoke.up.sql"))
	c.Assert(plannedStatements(c, plan.Stdout), qt.DeepEquals, sqlStatements(up), qt.Commentf("plan:\n%s\nup file:\n%s", plan.Stdout, up))
	c.Assert(up, qt.Contains, "REVOKE SELECT ON * FROM `"+role+"`;")
	c.Assert(up, qt.Contains, "REVOKE INSERT ON `items` FROM `"+role+"`;")
}

// plannedStatements are the statements under the migration SQL heading of
// `migrations plan` output, up to the line that counts them.
func plannedStatements(c *qt.C, stdout string) []string {
	c.Helper()
	_, sql, found := strings.Cut(stdout, "=== MIGRATION SQL ===\n")
	c.Assert(found, qt.IsTrue, qt.Commentf("stdout:\n%s", stdout))
	sql, _, found = strings.Cut(sql, "\nGenerated ")
	c.Assert(found, qt.IsTrue, qt.Commentf("stdout:\n%s", stdout))
	return sqlStatements(sql)
}

// sqlStatements are the statements of script without their comments, in
// order. A directive is a comment, so the up file's lock and statement
// timeouts are left out with the rest.
func sqlStatements(script string) []string {
	statements := make([]string, 0)
	for _, statement := range sqlutil.SplitStatementsWithComments(script) {
		statements = append(statements, strings.TrimSpace(sqlutil.StripComments(statement)))
	}
	return slices.DeleteFunc(statements, func(statement string) bool { return statement == "" })
}
