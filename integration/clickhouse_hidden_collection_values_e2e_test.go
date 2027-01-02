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
	c.Assert(clean.Stdout, qt.Contains, run.text(`Not compared: named collection value "P_source.password": Ptah reads no value from a server, so only the key was compared`))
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

// TestUncomparedCollectionValuesAreNamedE2E runs the commands that compare, plan or
// verify a schema over a collection whose password the target holds with another
// value, which no side shows. Each of them finds no change, and each says which
// values it did not compare, whichever side of a diff the database is on. The exit
// status is the one of a schema without a difference, as `schema drift` gives it.
func TestUncomparedCollectionValuesAreNamedE2E(t *testing.T) {
	const (
		hidden   = "P_source was compared in part between --from and --to: the server does not show this account the values of host, password, so Ptah leaves them as they are; write a new value with ALTER NAMED COLLECTION in a migration"
		keys     = `"P_source.host", "P_source.password"`
		advice   = ", so only the key was compared; write a new value with ALTER NAMED COLLECTION in a migration"
		variable = ": " + keys + ": the schema names an environment variable in place of the value" + advice
		servers  = ": " + keys + ": Ptah reads no value from a server" + advice
		skipped  = "2 named collection values were not compared"
		sides    = skipped + " between --from and --to"
		database = skipped + " between the database and the desired schema" + variable
		synced   = "no changes to be made"
		secret   = "Hidd3nvalue"
		held     = "Oth3rvalue"
	)
	c := qt.New(t)
	run := newServerObjectRun(c, dbtarget.ClickHouse, "DROP NAMED COLLECTION IF EXISTS P_source")
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouseDropLimit), "DROP DATABASE IF EXISTS %s"+dropTail, renameInPath)
	onTarget, onDev := connectDevDialect(c, target), connectDevDialect(c, run.url)
	dropAfter(c, onTarget, run.text("DROP NAMED COLLECTION IF EXISTS P_source"))
	const table = "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192"
	rebuildExec(c, onTarget, table)
	rebuildExec(c, onTarget, run.text("CREATE NAMED COLLECTION P_source AS host = 'h', password = '"+held+"'"))
	derived := "PTAH_SECRET_COLLECTION_" + strings.ToUpper(run.prefix) + "SOURCE_"
	run.env = append(run.env, "PTAH_TRUST_REPLAY_SQL=1", derived+"HOST=h", derived+"PASSWORD="+secret)
	byVariable := table + ";\nCREATE NAMED COLLECTION P_source AS host = $" + derived + "HOST, password = $" + derived + "PASSWORD;\n"
	run.file(c, "literal.sql", table+";\nCREATE NAMED COLLECTION P_source AS host = 'h', password = '"+secret+"';\n")
	run.file(c, "variable.sql", byVariable)
	run.file(c, "migrations/0000000001_init.up.sql", byVariable)
	run.file(c, "migrations/0000000001_init.down.sql", "DROP TABLE t;\nDROP NAMED COLLECTION P_source;\n")
	// Another test can leave a collection on the server, and a diff to a database
	// plans every one the server holds.
	planned := run.text("NAMED COLLECTION P_source")
	sources := strings.NewReplacer("TARGET", target, "DEV", run.url)
	tests := []struct {
		name            string
		binary          clirun.Target
		args            []string
		stdout, message string
	}{
		{"a value to a database", clirun.Ptah, []string{"schema", "diff", "--from", "literal.sql", "--to", "TARGET"}, "", hidden},
		{"a value to a database through a dev server", clirun.Ptah, []string{"schema", "diff", "--from", "literal.sql", "--to", "TARGET", "--dev-url", "DEV"}, "", sides + servers},
		{"a value to a database, compat", clirun.Compat, []string{"schema", "diff", "--from", "file://literal.sql", "--to", "TARGET", "--dev-url", "DEV"}, "", sides + servers},
		{"a database to a value", clirun.Ptah, []string{"schema", "diff", "--from", "TARGET", "--to", "literal.sql"}, synced, hidden},
		{"a database to a variable", clirun.Ptah, []string{"schema", "diff", "--from", "TARGET", "--to", "variable.sql"}, synced, sides + variable},
		{"a variable to a database", clirun.Ptah, []string{"schema", "diff", "--from", "variable.sql", "--to", "TARGET"}, "", sides + variable},
		{"a database to a variable, compat", clirun.Compat, []string{"schema", "diff", "--from", "TARGET", "--to", "file://variable.sql", "--dev-url", "DEV"}, synced, sides + variable},
		{"schema apply", clirun.Ptah, []string{"schema", "apply", "--db-url", "TARGET", "--schema-file", "variable.sql", "--auto-approve"}, synced, database},
		{"schema plan", clirun.Ptah, []string{"schema", "plan", "--db-url", "TARGET", "--schema-file", "variable.sql", "--dry-run"}, synced, database},
		{"schema apply, compat", clirun.Compat, []string{"schema", "apply", "--url", "TARGET", "--to", "file://variable.sql", "--dev-url", "DEV", "--auto-approve"}, synced, database},
		{"migrations plan", clirun.Ptah, []string{"migrations", "plan", "--db-url", "TARGET", "--schema-file", "variable.sql"}, "no executable migration statements", database},
		{"migrations generate", clirun.Ptah, []string{"migrations", "generate", "--db-url", "TARGET", "--schema-file", "variable.sql", "--migrations-dir", "generated", "--name", "same"}, "no migration files generated", database},
		{"schema drift", clirun.Ptah, []string{"schema", "drift", "--db-url", "TARGET", "--schema-file", "variable.sql"}, "No schema drift found, but " + skipped, ""},
		{"schema compare", clirun.Ptah, []string{"schema", "compare", "--db-url", "TARGET", "--schema-file", "variable.sql", "--exit-code"}, "No schema differences detected, but " + skipped, ""},
		{"migrations baseline", clirun.Ptah, []string{"migrations", "baseline", "--db-url", "TARGET", "--migrations-dir", "migrations", "--shadow-db", "DEV"}, "Baselined 1 migration(s)", skipped + " between the database and the replayed migrations" + servers},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			args := make([]string, len(test.args))
			for i, arg := range test.args {
				args[i] = sources.Replace(arg)
			}

			result := clirun.Run(c, test.binary, clirun.Options{Dir: run.dir, Env: run.env}, args...)

			// A replay leaves its collection on the dev server, and the next one creates it.
			rebuildExec(c, onDev, run.text("DROP NAMED COLLECTION IF EXISTS P_source"))
			c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", result.Stdout, result.Stderr))
			c.Assert(result.Stdout, qt.Contains, test.stdout)
			c.Assert(result.Stdout, qt.Not(qt.Contains), planned)
			c.Assert(result.Stderr, qt.Contains, run.text(test.message))
			c.Assert(result.Stdout+result.Stderr, qt.Not(qt.Matches), "(?s).*("+secret+"|"+held+").*")
		})
	}

	rebuildExec(c, onDev, table)
	rebuildExec(c, onDev, run.text("CREATE NAMED COLLECTION P_source AS host = 'h', password = '"+secret+"'"))
	for _, binary := range []clirun.Target{clirun.Ptah, clirun.Compat} {
		between := clirun.Run(c, binary, clirun.Options{Dir: run.dir, Env: run.env}, "schema", "diff", "--from", target, "--to", run.url)
		c.Assert(between.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", between.Stdout, between.Stderr))
		c.Assert(between.Stdout, qt.Not(qt.Contains), planned)
		c.Assert(between.Stderr, qt.Contains, run.text(sides+servers))
	}
	cases := filepath.Dir(run.file(c, "cases/a.yaml", "cases:\n  - name: held\n    steps:\n      - apply_schema: true\n"))
	tested := run.ptah(c, "schema", "test", "--db-url", run.url, "--schema-file", "variable.sql", "--dir", cases)
	c.Assert(tested.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", tested.Stdout, tested.Stderr))
	c.Assert(tested.Stdout, qt.Contains, run.text(`desired schema already applied; not planned: named collection value "P_source.host": the schema names an environment variable`))
}

// TestFormattedDriftReportNamesUncomparedValuesE2E reads the drift report of
// ptah-compat through a template. The template has the fields Atlas documents, and
// none says that the password changed by hand was not compared. So the run says it
// on standard error, and standard output stays the document.
func TestFormattedDriftReportNamesUncomparedValuesE2E(t *testing.T) {
	c := qt.New(t)
	run := newServerObjectRun(c, dbtarget.ClickHouse, "DROP NAMED COLLECTION IF EXISTS P_source")
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouseDropLimit), "DROP DATABASE IF EXISTS %s"+dropTail, renameInPath)
	onTarget := connectDevDialect(c, target)
	dropAfter(c, onTarget, run.text("DROP NAMED COLLECTION IF EXISTS P_source"))
	derived := "PTAH_SECRET_COLLECTION_" + strings.ToUpper(run.prefix) + "SOURCE_"
	run.env = append(run.env, "PTAH_TRUST_REPLAY_SQL=1", "PTAH_ATLAS_MIGRATE_DRIFT=1", derived+"PASSWORD=applied")
	run.file(c, "migrations/20270101000000_init.sql", "CREATE NAMED COLLECTION P_source AS password = $"+derived+"PASSWORD;\n")
	run.file(c, "migrations/20270101000001_t.sql", "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;\n")
	compat := func(args ...string) clirun.Result {
		result := clirun.Run(c, clirun.Compat, clirun.Options{Dir: run.dir, Env: run.env}, append(args, "--dir", "file://migrations")...)
		c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", result.Stdout, result.Stderr))
		return result
	}
	compat("migrate", "hash")
	compat("migrate", "apply", "--url", target)
	rebuildExec(c, onTarget, run.text("ALTER NAMED COLLECTION P_source SET password = 'changed'"))

	drift := compat("migrate", "drift", "--url", target, "--dev-url", run.url, "--format", "{{ .Drifted }}")

	c.Assert(strings.TrimSpace(drift.Stdout), qt.Equals, "false")
	c.Assert(drift.Stderr, qt.Contains, run.text(`Not compared: named collection value "P_source.password": Ptah reads no value from a server`))

	// The plan of a rollback calls its sides what they are, because the command has
	// no --from and no --to.
	rebuildExec(c, connectDevDialect(c, run.url), run.text("DROP NAMED COLLECTION IF EXISTS P_source"))
	rollback := run.ptah(c, "migrations", "down", "--plan", "--dry-run", "--target", "20270101000000", "--db-url", target, "--shadow-db", run.url,
		"--migrations-dir", "migrations", "--dir-format", "atlas", "--revision-format", "atlas")
	c.Assert(rollback.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", rollback.Stdout, rollback.Stderr))
	c.Assert(rollback.Stdout, qt.Contains, "DROP TABLE")
	c.Assert(rollback.Stderr, qt.Contains, "1 named collection value was not compared between the database and the schema the migrations make at the target version")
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

// TestSchemaPlanFromAFileReadsTheReplayDeclarationE2E builds the schema of --from
// on the dev database, which creates a named collection on the whole server. The
// guard refuses this statement until the operator trusts the SQL, for `schema
// plan` as for the verbs that check its file.
func TestSchemaPlanFromAFileReadsTheReplayDeclarationE2E(t *testing.T) {
	c := qt.New(t)
	run := newServerObjectRun(c, dbtarget.ClickHouse, "DROP NAMED COLLECTION IF EXISTS P_source")
	dropAfter(c, connectDevDialect(c, run.url), run.text("DROP NAMED COLLECTION IF EXISTS P_source"))
	run.env = append(run.env, "PTAH_SECRET_COLLECTION_"+strings.ToUpper(run.prefix)+"SOURCE_HOST=h")
	schema := func(name, columns string) string {
		return "file://" + filepath.ToSlash(run.file(c, name, "CREATE TABLE t (id UInt64"+columns+") ENGINE = MergeTree ORDER BY id;\n"+
			"CREATE NAMED COLLECTION P_source AS host = 'h';\n"))
	}
	args := []string{"schema", "plan", "--from", schema("from.sql", ""), "--to", schema("to.sql", ", b UInt8"), "--dev-url", run.url, "--dry-run", "--name", "wider"}

	refused := clirun.Run(c, clirun.Compat, clirun.Options{Dir: run.dir, Env: run.env}, args...)
	c.Assert(refused.ExitCode, qt.Equals, 1)
	c.Assert(refused.Stderr, qt.Contains, "PTAH_TRUST_REPLAY_SQL=1")

	planned := clirun.Run(c, clirun.Compat, clirun.Options{Dir: run.dir, Env: append(run.env, "PTAH_TRUST_REPLAY_SQL=1")}, args...)
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Contains, "ADD COLUMN `b` UInt8")
}
