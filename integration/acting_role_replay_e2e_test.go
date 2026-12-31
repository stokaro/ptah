//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

const (
	// noInheritance makes the applying role a member of {low} that may give an
	// object to it and holds none of its rights.
	noInheritance = "GRANT {low} TO {applier} WITH INHERIT FALSE, SET TRUE;\n"
	// actingViews is a view that a rebuild drops and creates ahead of titles,
	// and actingRule a rule on titles that writes to it. The rebuild takes the
	// rule off before it drops the view.
	actingViews = "CREATE VIEW aliases AS SELECT id, title FROM notes;\n" + securedViews
	actingRule  = "CREATE RULE pass AS ON INSERT TO titles DO INSTEAD INSERT INTO aliases VALUES (new.id, new.title);\n"
	// actingOwner gives titles to {low}, with a privilege of the applying role on
	// it, which fills the materialized view.
	actingOwner = `ALTER VIEW aliases OWNER TO {applier};
ALTER VIEW titles OWNER TO {low};
ALTER MATERIALIZED VIEW title_copy OWNER TO {applier};
SET ROLE {low};
GRANT SELECT ON titles TO {applier};
RESET ROLE;
`
)

// actingTarget is a target on which the applying role has to act as the owner of
// a view: in a rebuild for rule, which exists on the view, and for its own
// privilege, and in the rollback of a removed view.
func actingTarget(c *qt.C, rule string) (target heldStateTarget, address string) {
	c.Helper()
	return restrictedApplier(c, securedNotes+noInheritance+actingViews+rule+actingOwner+"REFRESH MATERIALIZED VIEW title_copy;\n")
}

// TestGeneratedRoleChangeReplaysE2E generates a migration that acts as the
// owner of a view, before its drops and after them, and hands the directory to
// each command that replays it on a dev database. The replay leaves the role
// changes out and runs the statements between them. Each command succeeds,
// except that `migrate lint` exits 1 for the drops it reports.
func TestGeneratedRoleChangeReplaysE2E(t *testing.T) {
	c := qt.New(t)
	target, address := actingTarget(c, actingRule)
	native, atlas := filepath.Join(target.dir, "native"), filepath.Join(target.dir, "atlas")
	schema := target.schemaFile(c, target.names.Replace(heldStateSchema("20")+securedPolicy+actingViews))
	target.ptah(c, "migrations", "generate", "--db-url", address, "--migrations-dir", native, "--schema-file", schema, "--name", "change")
	generated, err := filepath.Glob(filepath.Join(native, "*.up.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(generated, qt.HasLen, 1)
	change, err := os.ReadFile(generated[0])
	c.Assert(err, qt.IsNil)
	c.Assert(strings.Count(string(change), target.names.Replace(`SET ROLE "{low}";`)), qt.Equals, 2, qt.Commentf("%s", change))
	base := []byte(target.names.Replace(heldStateSchema("10") + securedPolicy + "GRANT SELECT ON notes TO {low};\n" + actingViews + actingRule))
	c.Assert(os.MkdirAll(atlas, 0o750), qt.IsNil)
	for path, body := range map[string][]byte{
		filepath.Join(native, "0000000001_base.up.sql"): base, filepath.Join(native, "0000000001_base.down.sql"): []byte("SELECT 1;\n"),
		filepath.Join(atlas, "0000000001_base.sql"): base, filepath.Join(atlas, "0000000002_change.sql"): change,
	} {
		c.Assert(os.WriteFile(path, body, 0o600), qt.IsNil)
	}
	dev := postgresScratchDevURL(c, "ptah_acting_role_dev")
	run := func(binary clirun.Target, args ...string) clirun.Result {
		return clirun.Run(c, binary, clirun.Options{Dir: target.dir}, args...)
	}
	c.Assert(run(clirun.Ptah, "migrations", "hash", "--migrations-dir", native).ExitCode, qt.Equals, 0)
	c.Assert(run(clirun.Compat, "migrate", "hash", "--dir", "file://"+filepath.ToSlash(atlas)).ExitCode, qt.Equals, 0)

	for _, test := range []struct {
		name   string
		binary clirun.Target
		args   []string
		exit   int
	}{
		{name: "migrations validate", binary: clirun.Ptah, args: []string{"migrations", "validate", "--migrations-dir", native, "--dev-url", dev}},
		{name: "migrations lint", binary: clirun.Ptah, args: []string{"migrations", "lint", "--migrations-dir", native, "--dev-url", dev, "--fail-on", "none"}},
		{name: "migrations checkpoint", binary: clirun.Ptah, args: []string{"migrations", "checkpoint", "--migrations-dir", native, "--shadow-db", dev, "--dry-run"}},
		{name: "migrate validate", binary: clirun.Compat, args: []string{"migrate", "validate", "--dir", "file://" + filepath.ToSlash(atlas), "--dev-url", dev}},
		{name: "migrate lint", binary: clirun.Compat, args: []string{"migrate", "lint", "--dir", "file://" + filepath.ToSlash(atlas), "--dev-url", dev, "--latest", "1"}, exit: 1},
		{name: "migrate diff", binary: clirun.Compat, args: []string{"migrate", "diff", "none", "--dir", "file://" + filepath.ToSlash(atlas), "--dev-url", dev, "--to", "file://" + filepath.ToSlash(schema)}},
		{name: "schema apply", binary: clirun.Compat, args: []string{"schema", "apply", "--url", address, "--to", "file://" + filepath.ToSlash(schema), "--dev-url", dev, "--auto-approve"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := run(test.binary, test.args...)

			c.Assert(got.ExitCode, qt.Equals, test.exit, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			c.Assert(got.Stdout+got.Stderr, qt.Not(qt.Contains), "SQLSTATE")
			c.Assert(got.Stdout+got.Stderr, qt.Not(qt.Contains), "migration replay rejects")
		})
	}
	c.Assert(target.copiedTitles(c), qt.DeepEquals, []string{"open"})
}

// TestMigrationsDownReturnsAViewToAnOwnerItDoesNotInheritE2E removes a view and
// a materialized view filled from it, and rolls back as a member of the view's
// owner that does not hold the owner's rights. The materialized view needs the
// privilege of that role on the view, so the rollback grants it first. The
// rows, the owners and the access lists are as they were.
func TestMigrationsDownReturnsAViewToAnOwnerItDoesNotInheritE2E(t *testing.T) {
	c := qt.New(t)
	target, address := actingTarget(c, "")
	before := target.state(c)
	target.url = address

	down := target.upAndDown(c, target.names.Replace(heldStateSchema("10")+securedPolicy))

	c.Assert(down, qt.Contains, target.names.Replace(`-- The view public.titles belonged to role "{low}". The role that runs this statement needs the right to SET ROLE to "{low}"`))
	c.Assert(target.state(c), qt.DeepEquals, before)
	c.Assert(target.copiedTitles(c), qt.DeepEquals, []string{"open"})
}

// TestMigrationsDownRefusesAnOwnerItMayNotGiveBackE2E removes a view of another
// role, which the owner of the schema may do, and rolls back as a role that may
// not give the view back. The rollback is refused before its first statement,
// with the view, the role and the way out, so the version stays and nothing
// failed is recorded. With the membership it names, the same rollback runs.
func TestMigrationsDownRefusesAnOwnerItMayNotGiveBackE2E(t *testing.T) {
	c := qt.New(t)
	applier := newViewOwnerApplier(c, viewOwnerEngines[0])
	target := newHeldStateTarget(c, applier.expand("ALTER SCHEMA public OWNER TO {applier};\n"+heldStateSchema("10")+
		"ALTER TABLE notes OWNER TO {applier};\nALTER TABLE erased OWNER TO {applier};\nGRANT USAGE, CREATE ON SCHEMA public TO {low};\n"+
		"CREATE VIEW titles AS SELECT id, title FROM notes;\nALTER VIEW titles OWNER TO {low};\n"))
	address := applier.url(c, viewOwnerTarget{url: target.url})
	before := target.state(c)
	migrations := filepath.Join(target.dir, "migrations")
	target.ptah(c, "migrations", "generate", "--db-url", address, "--migrations-dir", migrations, "--schema-file", target.schemaFile(c, heldStateSchema("10")), "--name", "remove")
	target.ptah(c, "migrations", "up", "--db-url", address, "--migrations-dir", migrations, "--allow-destructive")
	down := []string{"migrations", "down", "--db-url", address, "--migrations-dir", migrations, "--target", "0", "--confirm"}
	removed := target.state(c)

	refused := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: target.dir}, down...)

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(refused.Stderr, qt.Contains, applier.expand(target.names.Replace(`ALTER VIEW "public"."titles" OWNER TO "{low}" gives the view to role "{low}", `+
		`which connected role "{applier}" may not give an object to: `+refusalSET+`; "{low}" owned the view before the migration, so run GRANT "{low}" TO "{applier}" WITH SET TRUE`)))
	c.Assert(refused.Stderr, qt.Not(qt.Contains), "SQLSTATE 42501")
	c.Assert(target.state(c), qt.DeepEquals, removed)
	c.Assert(target.ptah(c, "migrations", "status", "--db-url", address, "--migrations-dir", migrations), qt.Not(qt.Contains), "dirty")
	_, err := target.db.ExecContext(c.Context(), applier.expand(target.names.Replace("GRANT {low} TO {applier} WITH SET TRUE")))
	c.Assert(err, qt.IsNil)
	target.ptah(c, down...)
	c.Assert(target.state(c), qt.DeepEquals, before)
}
