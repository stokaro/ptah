//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/enumrebuild"
)

// orderedTable is a table over the enum st, and heldOrder the enum as a tool
// leaves it that adds each new value at the end.
const (
	orderedTable  = "CREATE TABLE t (id int PRIMARY KEY, s st"
	heldOrder     = "CREATE TYPE st AS ENUM ('low','high','medium'); "
	declaredOrder = "CREATE TYPE st AS ENUM ('low','medium','high'); "
)

// tableFileQuery is the file the server keeps the table t in. A statement that
// writes the table again puts it in another one.
const tableFileQuery = "SELECT pg_relation_filenode('t')::text"

// heldOrderDatabase is a database whose enum has another order than
// declaredOrder, with a row.
func heldOrderDatabase(c *qt.C) string {
	c.Helper()
	return databaseBuiltFrom(c, heldOrder+orderedTable+"); INSERT INTO t VALUES (1, 'high');")
}

// orderAppliers are the commands that change a database, for the native binary
// and for the compatibility one.
var orderAppliers = []struct {
	name string
	run  func(target, dev, schema string) (string, error)
}{
	{name: "ptah", run: func(target, _, schema string) (string, error) {
		return runPtahNativeOutcome("schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
	}},
	{name: "ptah-compat", run: func(target, dev, schema string) (string, error) {
		return runCompatVerb("schema", "apply", "--url", target, "--to", "file://"+filepath.ToSlash(schema), "--dev-url", dev, "--auto-approve")
	}},
}

// TestSchemaApplyLeavesTheOrderOfAnEnumE2E applies a schema whose enum has
// another order than the database, and compares the file of the table before and
// after. PostgreSQL changes the order only by writing every table of the enum
// again, and the order may differ with no edit of the schema, so an unattended
// run must not do that. Every other difference is applied.
func TestSchemaApplyLeavesTheOrderOfAnEnumE2E(t *testing.T) {
	tests := []struct {
		name, want string
		// values are what the enum holds afterwards, and columns the table.
		values, columns []string
	}{
		{name: "the order alone", want: declaredOrder + orderedTable + ");",
			values: []string{"st low,high,medium"}, columns: []string{"id integer", "s st"}},
		{name: "a new column beside it", want: declaredOrder + orderedTable + ", added int);",
			values: []string{"st low,high,medium"}, columns: []string{"added integer", "id integer", "s st"}},
		{name: "a new value beside it", want: "CREATE TYPE st AS ENUM ('low','minor','medium','high'); " + orderedTable + ");",
			values: []string{"st low,minor,high,medium"}, columns: []string{"id integer", "s st"}},
	}
	for _, applier := range orderAppliers {
		for _, test := range tests {
			t.Run(applier.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				target := heldOrderDatabase(c)
				dev, _ := scratchReplayDatabase(c)
				schema := writeSchemaSQL(c, test.want)
				file := readStrings(c, target, tableFileQuery)

				out, err := applier.run(target, dev, schema)

				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
				c.Assert(strings.Count(out, "NOT PLANNED: enum public.st has its values in the order ('low', 'high', 'medium')"), qt.Equals, 1)
				c.Assert(out, qt.Contains, "Set PTAH_POSTGRES_ENUM_REORDER=1 to plan it")
				c.Assert(out, qt.Not(qt.Contains), "Schema is synced")
				c.Assert(readStrings(c, target, tableFileQuery), qt.DeepEquals, file)
				c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, test.values)
				c.Assert(readStrings(c, target, enumTableQuery), qt.DeepEquals, test.columns)
			})
		}
	}
}

// TestSchemaApplyChangesTheOrderOfAnEnumOnRequestE2E is the other half: the
// variable asks for the order, the table is written again, and the next run finds
// nothing.
func TestSchemaApplyChangesTheOrderOfAnEnumOnRequestE2E(t *testing.T) {
	t.Setenv(enumrebuild.ReorderEnvVar, "1")
	for _, applier := range orderAppliers {
		t.Run(applier.name, func(t *testing.T) {
			c := qt.New(t)
			target := heldOrderDatabase(c)
			dev, _ := scratchReplayDatabase(c)
			schema := writeSchemaSQL(c, declaredOrder+orderedTable+");")
			file := readStrings(c, target, tableFileQuery)

			out, err := applier.run(target, dev, schema)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			again, err := applier.run(target, dev, schema)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", again))
			c.Assert(again, qt.Contains, "Schema is synced")
			c.Assert(readStrings(c, target, enumValuesQuery), qt.DeepEquals, []string{"st low,medium,high"})
			c.Assert(readStrings(c, target, tableFileQuery), qt.Not(qt.DeepEquals), file)
		})
	}
}

// TestSchemaApplyLeavesAnOrderItCannotChangeE2E holds the enum in a domain, which
// refuses the type created again. Nobody asked for that, so the run applies the
// other difference.
func TestSchemaApplyLeavesAnOrderItCannotChangeE2E(t *testing.T) {
	c := qt.New(t)
	target := databaseBuiltFrom(c, heldOrder+"CREATE DOMAIN d AS st; "+orderedTable+", e d);")
	schema := writeSchemaSQL(c, declaredOrder+"CREATE DOMAIN d AS st; "+orderedTable+", e d, added int);")

	out := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

	c.Assert(out, qt.Contains, "NOT PLANNED: enum public.st")
	c.Assert(readStrings(c, target, enumTableQuery), qt.DeepEquals, []string{"added integer", "e d", "id integer", "s st"})
}

// orderFiles are the desired schemas the file writers get. The directory builds
// the held order.
var orderFiles = []struct {
	name, want string
	// added is what the new files hold, and empty where the run writes none.
	added string
}{
	{name: "the order alone", want: declaredOrder + orderedTable + ");"},
	{name: "a new column beside it", want: declaredOrder + orderedTable + ", added int);", added: `ADD COLUMN "added"`},
}

// TestMigrationsGenerateLeavesTheOrderOfAnEnumE2E writes the migration files of a
// schema whose enum has another order than what the directory builds. A file
// holds the other difference alone, no file is written for the order, and the
// shadow check accepts the order the files leave.
func TestMigrationsGenerateLeavesTheOrderOfAnEnumE2E(t *testing.T) {
	for _, test := range orderFiles {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := directoryOf(c, map[string]string{"0000000001_init.up.sql": heldOrder + orderedTable + ");\n", "0000000001_init.down.sql": "DROP TABLE t; DROP TYPE st;\n"})
			dev, _ := scratchReplayDatabase(c)

			out, err := runPtahNativeOutcome("migrations", "generate", "--db-url", heldOrderDatabase(c), "--migrations-dir", dir,
				"--schema-file", writeSchemaSQL(c, test.want), "--name", "next", "--shadow-db", dev)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			assertFilesLeaveTheOrder(c, out, dir, test.added)
		})
	}
}

// TestMigrateDiffLeavesTheOrderOfAnEnumE2E is the same of ptah-compat.
func TestMigrateDiffLeavesTheOrderOfAnEnumE2E(t *testing.T) {
	for _, test := range orderFiles {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := directoryOf(c, map[string]string{"1_init.sql": heldOrder + orderedTable + ");\n"})
			dev, _ := scratchReplayDatabase(c)
			_, err := runCompatVerb("migrate", "hash", "--dir", "file://"+filepath.ToSlash(dir))
			c.Assert(err, qt.IsNil)

			out, err := runCompatVerb("migrate", "diff", "next", "--dir", "file://"+filepath.ToSlash(dir),
				"--to", "file://"+filepath.ToSlash(writeSchemaSQL(c, test.want)), "--dev-url", dev)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			assertFilesLeaveTheOrder(c, out, dir, test.added)
		})
	}
}

// assertFilesLeaveTheOrder checks that a run which printed out wrote added into
// dir and nothing about the enum, and that it named the order it left.
func assertFilesLeaveTheOrder(c *qt.C, out, dir, added string) {
	c.Helper()
	c.Assert(strings.Count(out, "warning: Not planned: enum public.st"), qt.Equals, 1, qt.Commentf("%s", out))
	c.Assert(out, qt.Not(qt.Matches), "(?s).*is synced with.*")
	written := laterFiles(c, dir)
	c.Assert(written, qt.Contains, added)
	c.Assert(written, qt.Not(qt.Contains), "ptah_old")
	c.Assert(written == "", qt.Equals, added == "")
}

// TestMigrateDiffRollbackRestoresTheHeldOrderE2E removes a value from an enum that
// has another order than the schema, in the layouts whose files hold a rollback.
// The rollback creates the type with every value where the directory had it. The
// file of goose holds both directions, and neither needs it outside a
// transaction.
func TestMigrateDiffRollbackRestoresTheHeldOrderE2E(t *testing.T) {
	const held = "CREATE TYPE st AS ENUM ('low','high','old','medium'); " + orderedTable + ");\n"
	tests := []struct {
		format string
		files  map[string]string
	}{
		{format: "golang-migrate", files: map[string]string{"1_init.up.sql": held, "1_init.down.sql": "DROP TABLE t; DROP TYPE st;\n"}},
		{format: "goose", files: map[string]string{"1_init.sql": "-- +goose Up\n" + held + "\n-- +goose Down\nDROP TABLE t;\nDROP TYPE st;\n"}},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			dir := directoryOf(c, test.files)
			dev, _ := scratchReplayDatabase(c)
			address := "file://" + filepath.ToSlash(dir) + "?format=" + test.format
			_, err := runCompatVerb("migrate", "hash", "--dir", address)
			c.Assert(err, qt.IsNil)

			out, err := runCompatVerb("migrate", "diff", "next", "--dir", address, "--dev-url", dev,
				"--to", "file://"+filepath.ToSlash(writeSchemaSQL(c, declaredOrder+orderedTable+");")))

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			files, err := filepath.Glob(filepath.Join(dir, "2*.sql"))
			c.Assert(err, qt.IsNil)
			var written strings.Builder
			for _, file := range files {
				content, err := os.ReadFile(file)
				c.Assert(err, qt.IsNil)
				written.Write(content)
			}
			c.Assert(written.String(), qt.Contains, `CREATE TYPE "public"."st" AS ENUM ('low', 'medium', 'high')`)
			c.Assert(written.String(), qt.Contains, `CREATE TYPE "public"."st" AS ENUM ('low', 'high', 'old', 'medium')`)
			c.Assert(written.String(), qt.Not(qt.Contains), "ADD VALUE")
			c.Assert(written.String(), qt.Not(qt.Contains), "NO TRANSACTION")
		})
	}
}

// directoryOf is a new directory with files.
func directoryOf(c *qt.C, files map[string]string) string {
	c.Helper()
	dir := c.TempDir()
	for name, content := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	return dir
}

// laterFiles is the text of every up file of dir except the first one.
func laterFiles(c *qt.C, dir string) string {
	c.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "2*.sql"))
	c.Assert(err, qt.IsNil)
	native, err := filepath.Glob(filepath.Join(dir, "1[0-9]*.up.sql"))
	c.Assert(err, qt.IsNil)
	var text strings.Builder
	for _, file := range append(files, native...) {
		content, err := os.ReadFile(file)
		c.Assert(err, qt.IsNil)
		text.Write(content)
	}
	return text.String()
}

// TestReportsNameTheOrderOfAnEnumE2E pins that a report shows the difference and
// that none calls the two synced.
func TestReportsNameTheOrderOfAnEnumE2E(t *testing.T) {
	reports := []struct {
		name, want string
		run        func(target, dev, schema string) (string, error)
	}{
		{name: "schema compare", want: "Not planned (1):\n  enum public.st", run: func(target, _, schema string) (string, error) {
			return runPtahNativeOutcome("schema", "compare", "--db-url", target, "--schema-file", schema)
		}},
		{name: "schema diff", want: "-- NOT PLANNED: enum public.st", run: func(target, _, schema string) (string, error) {
			return runPtahNativeOutcome("schema", "diff", "--from", target, "--to", "file://"+filepath.ToSlash(schema))
		}},
		{name: "schema drift", want: "No schema drift found, but an enum has its values in another order.", run: func(target, _, schema string) (string, error) {
			return runPtahNativeOutcome("schema", "drift", "--db-url", target, "--schema-file", schema)
		}},
		{name: "schema plan", want: "NOT PLANNED: enum public.st", run: func(target, _, schema string) (string, error) {
			return runPtahNativeOutcome("schema", "plan", "--db-url", target, "--schema-file", schema, "--dry-run")
		}},
		{name: "migrations plan", want: "-- NOT PLANNED: enum public.st", run: func(target, _, schema string) (string, error) {
			return runPtahNativeOutcome("migrations", "plan", "--db-url", target, "--schema-file", schema)
		}},
		{name: "schema diff of ptah-compat", want: "-- NOT PLANNED: enum public.st", run: func(target, dev, schema string) (string, error) {
			return runCompatVerb("schema", "diff", "--from", target, "--to", "file://"+filepath.ToSlash(schema), "--dev-url", dev)
		}},
	}
	for _, report := range reports {
		t.Run(report.name, func(t *testing.T) {
			c := qt.New(t)
			dev, _ := scratchReplayDatabase(c)

			out, err := report.run(heldOrderDatabase(c), dev, writeSchemaSQL(c, declaredOrder+orderedTable+");"))

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, report.want)
			c.Assert(out, qt.Not(qt.Matches), "(?s).*(is|are) synced.*")
		})
	}
}

// TestSchemaApplyRatesTheTablesAnEnumRebuildWritesAgainE2E reads the rating a
// person approves: each converted table is named with what the statement does.
func TestSchemaApplyRatesTheTablesAnEnumRebuildWritesAgainE2E(t *testing.T) {
	c := qt.New(t)
	const tables = "CREATE TABLE t (id int PRIMARY KEY, s st); CREATE TABLE u (id int PRIMARY KEY, s st DEFAULT 'a'); " +
		"CREATE TABLE v (id int PRIMARY KEY, s st[] NOT NULL DEFAULT '{}'); CREATE TABLE w (id int PRIMARY KEY, s st[][]);"
	target := databaseBuiltFrom(c, heldEnum+tables)
	schema := writeSchemaSQL(c, declaredEnum+tables)

	out, err := runPtahNativeOutcome("schema", "apply", "--db-url", target, "--schema-file", schema)

	c.Assert(err, qt.IsNotNil)
	c.Assert(out, qt.Contains, "Plan rating: destructive")
	for _, table := range []string{"t", "u", "v", "w"} {
		c.Assert(out, qt.Contains, "warning: the type is created again, so the statement writes every row of the table again and holds an ACCESS EXCLUSIVE lock\n"+
			`  ALTER TABLE "public"."`+table+`" ALTER COLUMN "s" TYPE`)
	}
}

// TestStrictCompatNamesNoRequestItRefusesE2E reads the note under the strict
// policy of ptah-compat. The policy refuses the variable, so the note names the
// order and no way to ask for it.
func TestStrictCompatNamesNoRequestItRefusesE2E(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_ATLAS_STRICT_COMPAT", "1")
	dev, _ := scratchReplayDatabase(c)
	schema := writeSchemaSQL(c, declaredOrder+orderedTable+");")

	out, err := runCompatVerbWithPolicy(atlascompatpolicy.StrictCE(), "schema", "apply", "--url", heldOrderDatabase(c),
		"--to", "file://"+filepath.ToSlash(schema), "--dev-url", dev, "--auto-approve")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "NOT PLANNED: enum public.st has its values in the order ('low', 'high', 'medium')")
	c.Assert(out, qt.Not(qt.Contains), "PTAH_POSTGRES_ENUM_REORDER")
}
