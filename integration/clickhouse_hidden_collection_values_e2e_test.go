//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestDevServerHidesCollectionValuesE2E runs the commands that compare a schema
// with a dev server, for a schema that states the values of a named collection.
// The dev server shows none of them, and the guard refuses the setting that would.
// Each command compares the keys, says that it did not compare the values, and
// goes on: it verifies a generated migration, plans the next one from a replayed
// history, and checks the target for drift. A key that differs is still found. The
// target is a second server, since both would hold one collection otherwise.
func TestDevServerHidesCollectionValuesE2E(t *testing.T) {
	const (
		hidden = "the server does not show this account the values of host, password"
		secret = "Hidd3nvalue"
	)
	c := qt.New(t)
	run := newServerObjectRun(c, dbtarget.ClickHouse, "DROP NAMED COLLECTION IF EXISTS P_source")
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouseDropLimit), "DROP DATABASE IF EXISTS %s"+dropTail, renameInPath)
	onTarget := connectDevDialect(c, target)
	dropAfter(c, onTarget, run.text("DROP NAMED COLLECTION IF EXISTS P_source"))
	derived := "PTAH_SECRET_COLLECTION_" + strings.ToUpper(run.prefix) + "SOURCE_"
	run.env = append(run.env, "PTAH_TRUST_REPLAY_SQL=1", derived+"HOST=h", derived+"PASSWORD="+secret, derived+"PORT=1")
	schema := func(name, columns, keys string) string {
		return run.file(c, name, "CREATE TABLE t (id UInt64"+columns+") ENGINE = MergeTree ORDER BY id;\n"+
			"CREATE NAMED COLLECTION P_source AS host = 'h', password = '"+secret+"'"+keys+";\n")
	}
	first, wider, longer := schema("first.sql", "", ""), schema("wider.sql", ", b UInt8", ""), schema("longer.sql", ", b UInt8", ", port = 1")
	native, atlas := filepath.Join(run.dir, "native"), filepath.Join(run.dir, "atlas")
	c.Assert(os.Mkdir(native, 0o755), qt.IsNil)
	c.Assert(os.Mkdir(atlas, 0o755), qt.IsNil)
	// A replay leaves its collection on the dev server, and the next one creates it
	// again.
	command := func(target clirun.Target, wantExit int, args ...string) clirun.Result {
		result := clirun.Run(c, target, clirun.Options{Dir: run.dir, Env: run.env}, args...)
		c.Assert(result.ExitCode, qt.Equals, wantExit, qt.Commentf("%v\n%s\n%s", args, result.Stdout, result.Stderr))
		c.Assert(result.Stdout+result.Stderr, qt.Not(qt.Contains), secret)
		rebuildExec(c, connectDevDialect(c, run.url), run.text("DROP NAMED COLLECTION IF EXISTS P_source"))
		return result
	}
	generate := func(name, file string) clirun.Result {
		return command(clirun.Ptah, 0, "migrations", "generate", "--db-url", target, "--schema-file", file, "--migrations-dir", native, "--name", name, "--shadow-db", run.url)
	}
	up := func() {
		command(clirun.Ptah, 0, "migrations", "up", "--db-url", target, "--migrations-dir", native)
	}
	drift := func(exit int) clirun.Result {
		return command(clirun.Ptah, exit, "migrations", "drift", "--db-url", target, "--migrations-dir", native, "--shadow-db", run.url)
	}
	diff := func(name, file string) clirun.Result {
		return command(clirun.Compat, 0, "migrate", "diff", name, "--dir", "file://"+filepath.ToSlash(atlas), "--to", "file://"+filepath.ToSlash(file), "--dev-url", run.url)
	}
	holds := func(dir, name string, want ...string) {
		text := filesBelow(c, dir, "")
		_, written, found := strings.Cut(text, name)
		c.Assert(found, qt.IsTrue, qt.Commentf("%s", text))
		for _, part := range want {
			c.Assert(written, qt.Contains, run.text(part))
		}
	}

	c.Assert(generate("first", first).Stderr, qt.Contains, run.text("P_source was compared in part between the shadow database and the desired schema: "+hidden))
	up()
	clean := drift(0)
	c.Assert(clean.Stdout, qt.Contains, "No drift: the database matches the schema its 1 applied migration produces")
	c.Assert(clean.Stdout, qt.Contains, run.text(`Not compared: named collection value "P_source.password": the statements name an environment variable in place of the value`))
	c.Assert(generate("wider", wider).Stderr, qt.Contains, "was compared in part between the shadow database and the desired schema")
	up()
	generate("longer", longer)
	holds(native, "_longer.up.sql", "ALTER NAMED COLLECTION P_source SET port = $PTAH_SECRET_COLLECTION_")

	plan := filepath.Join(run.dir, "plan.json")
	command(clirun.Ptah, 0, "schema", "plan", "--db-url", target, "--schema-file", longer, "--save", "--output", plan)
	applied := command(clirun.Compat, 0, "schema", "apply", "--url", target, "--to", "file://"+filepath.ToSlash(longer), "--plan", "file://"+filepath.ToSlash(plan), "--dev-url", run.url, "--auto-approve")
	c.Assert(applied.Stderr, qt.Contains, run.text("P_source was compared in part between the rehearsed plan and the desired schema: "+hidden))
	c.Assert(applied.Stderr, qt.Contains, run.text("P_source was compared in part between the database and the desired schema: "+hidden))
	c.Assert(drift(1).Stdout, qt.Contains, run.text("P_source"))

	diff("first", first)
	c.Assert(diff("wider", wider).Stderr, qt.Contains, run.text("P_source was compared in part between the replayed migration directory and --to: "+hidden))
	holds(atlas, "_wider.sql", "ADD COLUMN `b` UInt8")
	c.Assert(diff("same", wider).Stdout, qt.Contains, "no changes to be made")
	diff("longer", longer)
	holds(atlas, "_longer.sql", "ALTER NAMED COLLECTION P_source SET port = $PTAH_SECRET_COLLECTION_")
}

// TestSchemaTestAppliesANamedCollectionE2E runs the cases of a schema test twice
// on one server. The collection of the schema belongs to the server, so the second
// run finds the one of the first. The values come from the schema and not from the
// environment.
func TestSchemaTestAppliesANamedCollectionE2E(t *testing.T) {
	for _, line := range clickHouseLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			run := newServerObjectRun(c, line.engine, "DROP NAMED COLLECTION IF EXISTS P_source")
			schema := run.file(c, "schema.sql", "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;\nCREATE NAMED COLLECTION P_source AS url = '"+pingURL+"', format = 'TSV', structure = 's String';\n")
			cases := filepath.Dir(run.file(c, "cases/a.yaml", "cases:\n  - name: again\n    steps:\n      - apply_schema: true\n      - exec: INSERT INTO t VALUES (1)\n"))
			for range 2 {
				tested := run.ptah(c, "schema", "test", "--db-url", run.url, "--schema-file", schema, "--dir", cases)

				c.Assert(tested.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", tested.Stdout, tested.Stderr))
				c.Assert(tested.Stdout, qt.Contains, "1 passed, 0 failed")
				c.Assert(reachesPing(c, run.url, run.text("P_source")), qt.IsNil)
			}
		})
	}
}
